package com.eignex.kumulant.stat.calibration

import com.eignex.koblas.DenseVector
import com.eignex.koblas.koblas
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.PairedStat
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requirePositiveBins
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.ResettableDoubleCounter
import com.eignex.kumulant.stream.resettableMode
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.math.abs

/**
 * Per-bin reliability snapshot for a binary probabilistic classifier.
 * Bins are equal-width over `[0, 1]` indexed by predicted probability.
 * Underlying sums use weights so soft labels and importance-weighted streams
 * compose correctly.
 */
@Serializable
@SerialName("ReliabilityResult")
data class ReliabilityResult(
    /** Number of equal-width probability bins covering `[0, 1]`. */
    val numBins: Int,
    /** `Sum w_i*prob_i` per bin. */
    val sumProbability: DoubleArray,
    /** `Sum w_i*outcome_i` per bin. */
    val sumOutcome: DoubleArray,
    /** `Sum w_i` per bin. */
    val totalWeights: DoubleArray,
) : Result,
    StatState {

    init {
        require(sumProbability.size == numBins && sumOutcome.size == numBins && totalWeights.size == numBins) {
            "ReliabilityResult arrays must have length numBins=$numBins"
        }
    }

    /** Mean predicted probability per bin (NaN where the bin is empty). */
    val meanProbability: DoubleArray get() = DoubleArray(numBins) { i ->
        if (totalWeights[i] > 0.0) sumProbability[i] / totalWeights[i] else Double.NaN
    }

    /**
     * Empirical outcome rate per bin (NaN where the bin is empty).
     *
     * Reflects the outcomes as given. `y` is not range-checked on the way in, so a caller
     * feeding outcomes outside `[0, 1]` gets a rate outside `[0, 1]` back rather than a
     * silently clamped one.
     */
    val outcomeRate: DoubleArray get() = DoubleArray(numBins) { i ->
        if (totalWeights[i] > 0.0) sumOutcome[i] / totalWeights[i] else Double.NaN
    }

    /**
     * Expected Calibration Error: weighted mean over bins of
     * `|meanProbability[i] - outcomeRate[i]|`. Empty bins contribute 0.
     */
    fun expectedCalibrationError(): Double {
        val totalW = koblas.sum(DenseVector.wrap(totalWeights))
        if (totalW <= 0.0) return 0.0
        var ece = 0.0
        for (i in 0 until numBins) {
            val w = totalWeights[i]
            if (w <= 0.0) continue
            val gap = abs(sumProbability[i] / w - sumOutcome[i] / w)
            ece += (w / totalW) * gap
        }
        return ece
    }

    override fun equals(other: Any?): Boolean = other is ReliabilityResult &&
        numBins == other.numBins &&
        sumProbability.contentEquals(other.sumProbability) &&
        sumOutcome.contentEquals(other.sumOutcome) &&
        totalWeights.contentEquals(other.totalWeights)

    override fun hashCode(): Int = 31 * (
        31 * (31 * numBins + sumProbability.contentHashCode()) +
            sumOutcome.contentHashCode()
        ) + totalWeights.contentHashCode()
}

/**
 * Reliability diagram primitive for binary probabilistic forecasts. Paired
 * input is `(predictedProbability, outcome)`; predictions are bucketed into
 * [numBins] equal-width bins across `[0, 1]`. Outcomes are typically `{0, 1}`
 * but soft labels and weighted updates work uniformly.
 *
 * Predictions outside `[0, 1]` are clamped to the nearest edge bin.
 *
 * **Use cases:** calibration diagnostics for probabilistic forecasters; the
 * raw material for reliability diagrams and Expected Calibration Error.
 * Pair with [com.eignex.kumulant.schema.ops.mseLoss] for the matching proper-scoring number.
 *
 * **Memory:** O([numBins]); three parallel Double arrays per bin.
 *
 * **Update:** O(1) per paired observation (three atomic adds on the
 * destination bin).
 *
 * **Concurrency:** Three independent striped atomic adds per update.
 * Lock-free and exact under every [Concurrency] level; bin assignment is
 * deterministic per prediction and increments commute.
 */
class ReliabilityStat(val numBins: Int, override val concurrency: Concurrency = Concurrency.None) :
    PairedStat<ReliabilityResult> {

    init {
        requirePositiveBins(numBins)
    }

    private val mode = concurrency.resettableMode()
    private val sumP: Array<ResettableDoubleCounter> = Array(numBins) { mode.newDouble(0.0) }
    private val sumO: Array<ResettableDoubleCounter> = Array(numBins) { mode.newDouble(0.0) }
    private val sumW: Array<ResettableDoubleCounter> = Array(numBins) { mode.newDouble(0.0) }

    override fun update(x: Double, y: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        // NaN predictions have no bin; dropping them preserves calibration counts.
        if (x.isNaN()) return
        val clamped = x.coerceIn(0.0, 1.0)
        val bin = (clamped * numBins).toInt().coerceIn(0, numBins - 1)
        // Write the denominator first and read it last to keep weights ahead of concurrent positive contributions.
        sumW[bin].add(weight)
        sumP[bin].add(clamped * weight)
        sumO[bin].add(y * weight)
    }

    override fun read(timestampNanos: Long): ReliabilityResult {
        val p = DoubleArray(numBins) { sumP[it].load() }
        val o = DoubleArray(numBins) { sumO[it].load() }
        val w = DoubleArray(numBins) { sumW[it].load() }
        return ReliabilityResult(numBins, p, o, w)
    }

    override fun validateMerge(values: ReliabilityResult) {
        require(values.numBins == numBins) {
            "numBins mismatch on merge: this=$numBins, other=${values.numBins}"
        }
    }

    override fun merge(values: ReliabilityResult, timestampNanos: Long) {
        validateMerge(values)
        // Denominator first, matching update(), so a concurrent reader cannot observe a
        // folded-in outcome whose weight has not landed yet.
        for (i in 0 until numBins) {
            sumW[i].add(values.totalWeights[i])
            sumP[i].add(values.sumProbability[i])
            sumO[i].add(values.sumOutcome[i])
        }
    }

    override fun reset() {
        for (i in 0 until numBins) {
            sumP[i].reset()
            sumO[i].reset()
            sumW[i].reset()
        }
    }

    override fun exportState(): ReliabilityResult = read()

    override fun validateState(state: StatState) {
        validateMerge(state.requireState<ReliabilityResult>(this))
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as ReliabilityResult
        for (i in 0 until numBins) {
            sumP[i].restore(restored.sumProbability[i])
            sumO[i].restore(restored.sumOutcome[i])
            sumW[i].restore(restored.totalWeights[i])
        }
    }

    override fun create(concurrency: Concurrency?) = ReliabilityStat(numBins, concurrency ?: this.concurrency)
}
