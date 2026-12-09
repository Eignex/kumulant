package com.eignex.kumulant.stat.decay

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stat.summary.WeightedMeanResult
import com.eignex.kumulant.stream.welfordLock
import com.eignex.kumulant.stream.welfordMode
import com.eignex.util.concurrent.guarded

/**
 * Exponentially weighted moving average driven by cumulative observation weight.
 *
 * Uses the biased-mean formulation: `biasedMean = biasedMean + a*(value - biasedMean)`
 * with `a = 1 - exp(-alpha*w)`. Read returns the bias-corrected value
 * `biasedMean / (1 - exp(-alpha*totalWeights))`.
 *
 * Merge blends smoothed summaries using their bias-correction weights. This
 * approximate combine does not replay the combined observations in order.
 *
 * **Use cases:** weight-windowed central tendency where elapsed time isn't
 * relevant but observation count is (e.g. a smooth average of the last ~N
 * predictions, regardless of how spaced apart they were). Reach for this over
 * [DecayingMeanStat] when the cadence is irregular and you want a per-sample
 * smoothing factor rather than wall-clock decay.
 *
 * **Memory:** O(1); two doubles plus a lock.
 *
 * **Update:** O(1) per observation.
 *
 * **Concurrency:** Coupled state locked under [Concurrency.Strict] and
 * [Concurrency.HighWrite]. [Concurrency.Relaxed] uses independent atomic cells
 * without a body lock, so snapshots can drift. Results depend on update order;
 * concurrent scheduling does not establish timestamp order.
 */
class EwmaMeanStat(
    /** Per-observation smoothing schedule. */
    val weighting: DecayWeighting.Alpha,
    override val concurrency: Concurrency = Concurrency.None,
) : SeriesStat<WeightedMeanResult> {

    constructor(alpha: Double, concurrency: Concurrency = Concurrency.None) :
        this(DecayWeighting.Alpha(alpha), concurrency)

    /** Decay rate per unit of observation weight; each update steps by `1 - exp(-alpha * weight)`. */
    val alpha: Double get() = weighting.alpha

    private val mode = concurrency.welfordMode()
    private val lock = concurrency.welfordLock()
    private val biasedMean = mode.newDouble(0.0)
    private val totalWeights = mode.newDouble(0.0)

    private val mean: Double
        get() {
            return weighting.debias(biasedMean.load(), totalWeights.load())
        }

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        lock.guarded {
            val a = weighting.correction(weight)
            biasedMean.add(a * (value - biasedMean.load()))
            totalWeights.add(weight)
        }
    }

    override fun merge(values: WeightedMeanResult, timestampNanos: Long) = lock.guarded {
        val localMean = this.mean
        val localWeight = totalWeights.load()
        val localEffectiveWeight = weighting.correction(localWeight)

        val remoteMean = values.mean
        val remoteWeight = values.totalWeights
        val remoteEffectiveWeight = weighting.correction(remoteWeight)

        val totalEffectiveWeight = localEffectiveWeight + remoteEffectiveWeight
        if (totalEffectiveWeight == 0.0) return@guarded

        val mergedMean =
            (localMean * localEffectiveWeight + remoteMean * remoteEffectiveWeight) / totalEffectiveWeight

        val newTotalWeight = localWeight + remoteWeight
        val newCorrection = weighting.correction(newTotalWeight)
        val targetBiasedMean = mergedMean * newCorrection

        biasedMean.add(targetBiasedMean - biasedMean.load())
        totalWeights.add(remoteWeight)
    }

    override fun reset() = lock.guarded {
        biasedMean.store(0.0)
        totalWeights.store(0.0)
    }

    override fun exportState(): WeightedMeanResult = read()

    override fun validateState(state: StatState) {
        state.requireState<WeightedMeanResult>(this)
    }

    override fun restoreState(state: StatState) {
        val restored = state.requireState<WeightedMeanResult>(this)
        lock.guarded {
            biasedMean.store(restored.mean * weighting.correction(restored.totalWeights))
            totalWeights.store(restored.totalWeights)
        }
    }

    override fun read(timestampNanos: Long) = lock.guarded {
        WeightedMeanResult(totalWeights.load(), mean)
    }

    override fun create(concurrency: Concurrency?) = EwmaMeanStat(weighting, concurrency ?: this.concurrency)
}
