package com.eignex.kumulant.stat.decay

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stat.summary.WeightedVarianceResult
import com.eignex.kumulant.stream.welfordLock
import com.eignex.kumulant.stream.welfordMode
import com.eignex.util.concurrent.guarded

/**
 * Exponentially weighted moving variance driven by cumulative observation weight.
 *
 * Tracks biased mean and biased second-moment `M2` via Welford-style delta updates,
 * then divides by the bias correction at read time.
 *
 * Merge blends smoothed summaries using their bias-correction weights. This
 * approximate combine does not replay the combined observations in order.
 *
 * **Use cases:** weight-windowed dispersion where elapsed time isn't relevant
 * but observation count is. Reach for this over [DecayingVarianceStat] when
 * the cadence is irregular; reach for
 * [com.eignex.kumulant.stat.summary.VarianceStat] if you need an
 * order-independent variance under contention.
 *
 * **Memory:** O(1); three doubles plus a lock.
 *
 * **Update:** O(1) per observation.
 *
 * **Concurrency:** Coupled state locked under [Concurrency.Strict] and
 * [Concurrency.HighWrite]. [Concurrency.Relaxed] uses independent atomic cells
 * without a body lock, so snapshots can drift. Results depend on update order;
 * concurrent scheduling does not establish timestamp order.
 */
class EwmaVarianceStat(
    /** Per-observation smoothing schedule. */
    val weighting: DecayWeighting.Alpha,
    override val concurrency: Concurrency = Concurrency.None,
) : SeriesStat<WeightedVarianceResult> {

    constructor(alpha: Double, concurrency: Concurrency = Concurrency.None) :
        this(DecayWeighting.Alpha(alpha), concurrency)

    /** Decay rate per unit of observation weight; each update steps by `1 - exp(-alpha * weight)`. */
    val alpha: Double get() = weighting.alpha

    private val mode = concurrency.welfordMode()
    private val lock = concurrency.welfordLock()
    private val biasedMean = mode.newDouble(0.0)
    private val biasedM2 = mode.newDouble(0.0)
    private val totalWeights = mode.newDouble(0.0)

    private val mean: Double
        get() {
            return weighting.debias(biasedMean.load(), totalWeights.load())
        }

    private val variance: Double
        get() {
            return weighting.debias(biasedM2.load(), totalWeights.load())
        }

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        lock.guarded {
            updateLocked(value, weight)
        }
    }

    private fun updateLocked(value: Double, weight: Double) {
        val a = weighting.correction(weight)

        val currentRawMean = biasedMean.load()
        val increment = a * (value - currentRawMean)

        // The new residual is the old residual times the surviving share of the old mass.
        // Subtracting a rounded, debiased mean from a large first value can invent variance.
        val oldWeight = totalWeights.load()
        val oldCorrection = weighting.correction(oldWeight)
        val oldMean = if (oldCorrection == 0.0) 0.0 else currentRawMean / oldCorrection
        val correction = weighting.correction(oldWeight + weight)
        val residual = value - oldMean
        val newResidual = if (correction == 0.0) {
            value
        } else {
            residual * ((1.0 - a) * (oldCorrection / correction))
        }
        biasedM2.add(a * (residual * newResidual - biasedM2.load()))
        biasedMean.add(increment)
        totalWeights.add(weight)
    }

    override fun merge(values: WeightedVarianceResult, timestampNanos: Long) = lock.guarded {
        val remoteWeightRaw = values.totalWeights
        if (remoteWeightRaw <= 0.0) return@guarded

        val localWeightRaw = totalWeights.load()
        val w1 = weighting.correction(localWeightRaw)
        val w2 = weighting.correction(remoteWeightRaw)
        val wSum = w1 + w2

        if (wSum == 0.0) return@guarded

        val localMean = this.mean
        val localVar = this.variance
        val remoteMean = values.mean
        val remoteVar = values.variance

        val mergedMean = (localMean * w1 + remoteMean * w2) / wSum
        val deltaMean = localMean - remoteMean
        val mergedVariance = ((w1 * localVar) + (w2 * remoteVar) + (w1 * w2 * deltaMean * deltaMean) / wSum) / wSum

        val newTotalWeight = localWeightRaw + remoteWeightRaw
        val newCorrection = weighting.correction(newTotalWeight)

        biasedMean.add(mergedMean * newCorrection - biasedMean.load())
        biasedM2.add(mergedVariance * newCorrection - biasedM2.load())
        totalWeights.add(remoteWeightRaw)
    }

    override fun reset() = lock.guarded {
        biasedMean.store(0.0)
        biasedM2.store(0.0)
        totalWeights.store(0.0)
    }

    override fun exportState(): WeightedVarianceResult = read()

    override fun validateState(state: StatState) {
        state.requireState<WeightedVarianceResult>(this)
    }

    override fun restoreState(state: StatState) {
        val restored = state.requireState<WeightedVarianceResult>(this)
        val correction = weighting.correction(restored.totalWeights)
        lock.guarded {
            biasedMean.store(restored.mean * correction)
            biasedM2.store(restored.variance * correction)
            totalWeights.store(restored.totalWeights)
        }
    }

    override fun read(timestampNanos: Long) = lock.guarded {
        WeightedVarianceResult(
            totalWeights.load(),
            mean,
            variance,
        )
    }

    override fun create(concurrency: Concurrency?) = EwmaVarianceStat(weighting, concurrency ?: this.concurrency)
}
