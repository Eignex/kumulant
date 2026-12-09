package com.eignex.kumulant.stat.score

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.PairedStat
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requirePositiveBins
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stat.StatDefaults
import com.eignex.kumulant.stream.ResettableDoubleCounter
import com.eignex.kumulant.stream.resettableMode
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * AUC snapshot with the per-bin counts needed for merge. [auc] is `NaN` until at
 * least one positive and one negative have been observed; consult
 * [totalPositives] / [totalNegatives] to detect that case.
 *
 * [totalPositives] and [totalNegatives] are the sums of [positives] and [negatives]
 * respectively; they are reported for convenience, not tracked independently. Merge folds
 * in the per-bin arrays only and recomputes the totals, so a hand-built result whose
 * totals disagree with its bins contributes its bins and its bins alone.
 */
@Serializable
@SerialName("AucResult")
data class AucResult(
    /** Estimated ROC area under curve at read time. */
    val auc: Double,
    /** Cumulative positive-label weight observed across the stream. */
    val totalPositives: Double,
    /** Cumulative negative-label weight observed across the stream. */
    val totalNegatives: Double,
    /** Per-bin positive weights, parallel to [negatives]. */
    val positives: DoubleArray,
    /** Per-bin negative weights, parallel to [positives]. */
    val negatives: DoubleArray,
    /** Inclusive lower bound on the score range. */
    val lowerBound: Double,
    /** Inclusive upper bound on the score range. */
    val upperBound: Double,
) : Result,
    StatState {

    /** Number of histogram bins (same length as [positives] / [negatives]). */
    val numBins: Int get() = positives.size

    init {
        require(positives.size == negatives.size) {
            "AucResult positives/negatives arrays must have the same length"
        }
    }

    // Double.equals, not ==: `auc` is NaN for an empty or freshly reset stat, and IEEE == makes NaN
    // unequal to itself, which would contradict the NaN-stable hashCode below. Hand-rolled only to
    // get contentEquals on the arrays.
    override fun equals(other: Any?): Boolean = other is AucResult &&
        auc.equals(other.auc) &&
        totalPositives.equals(other.totalPositives) &&
        totalNegatives.equals(other.totalNegatives) &&
        positives.contentEquals(other.positives) &&
        negatives.contentEquals(other.negatives) &&
        lowerBound.equals(other.lowerBound) &&
        upperBound.equals(other.upperBound)

    override fun hashCode(): Int {
        var h = 1
        h = 31 * h + auc.hashCode()
        h = 31 * h + totalPositives.hashCode()
        h = 31 * h + totalNegatives.hashCode()
        h = 31 * h + positives.contentHashCode()
        h = 31 * h + negatives.contentHashCode()
        h = 31 * h + lowerBound.hashCode()
        h = 31 * h + upperBound.hashCode()
        return h
    }
}

/**
 * Streaming binary ROC-AUC by score-binning. Each update is paired
 * `(score, label)` with `label  in  {0, 1}` (soft labels work too via the
 * convex split into pos/neg weights).
 *
 * Scores are bucketed into [numBins] equal-width buckets across
 * `[lowerBound, upperBound]`; out-of-range scores clamp to the edge bin. Per
 * read the bins are swept high-to-low and AUC is the trapezoidal area under
 * the resulting (FPR, TPR) curve. `O(numBins)` per read, two atomic adds per
 * update.
 *
 * Default range is `[0, 1]`, suitable for calibrated probability scores. For
 * raw classifier margins, pass a wider range or pre-sigmoid the score.
 *
 * **Use cases:** binary classifier discrimination monitoring; ranking
 * quality independent of threshold choice. Pair with [com.eignex.kumulant.schema.ops.mseLoss] or
 * [com.eignex.kumulant.schema.ops.logLoss] for proper-scoring complements.
 *
 * **Memory:** O([numBins]); two parallel double-cell arrays for positives and
 * negatives.
 *
 * **Update:** O(1) per paired observation (one atomic add per bin slot).
 * `read()` is O([numBins]) for the trapezoidal sweep.
 *
 * **Concurrency:** Two independent striped atomic adds per update. Lock-free
 * and exact under every [Concurrency] level; bin assignment is
 * deterministic per score and increments commute. The AUC computation at
 * `read()` is a single-threaded sweep of the bin snapshot.
 */
class AucStat(
    /** Number of histogram bins covering `[lowerBound, upperBound]`. */
    val numBins: Int = StatDefaults.AUC_NUM_BINS,
    /** Inclusive lower bound on the score range; out-of-range scores clamp to the edge bin. */
    val lowerBound: Double = StatDefaults.AUC_LOWER_BOUND,
    /** Inclusive upper bound on the score range; out-of-range scores clamp to the edge bin. */
    val upperBound: Double = StatDefaults.AUC_UPPER_BOUND,
    override val concurrency: Concurrency = Concurrency.None,
) : PairedStat<AucResult> {

    init {
        requirePositiveBins(numBins)
        require(upperBound > lowerBound) { "upperBound must be > lowerBound" }
    }

    private val mode = concurrency.resettableMode()
    private val pos: Array<ResettableDoubleCounter> = Array(numBins) { mode.newDouble(0.0) }
    private val neg: Array<ResettableDoubleCounter> = Array(numBins) { mode.newDouble(0.0) }
    private val binWidth: Double = (upperBound - lowerBound) / numBins

    override fun update(x: Double, y: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        // As in ReliabilityStat: coerceIn passes a NaN through and NaN.toInt() is 0, so a NaN score
        // lands in the bottom bin as a confident negative.
        val clamped = x.coerceIn(lowerBound, upperBound)
        val bin = ((clamped - lowerBound) / binWidth).toInt().coerceIn(0, numBins - 1)
        val posWeight = y * weight
        val negWeight = (1.0 - y) * weight
        if (posWeight != 0.0) pos[bin].add(posWeight)
        if (negWeight != 0.0) neg[bin].add(negWeight)
    }

    override fun read(timestampNanos: Long): AucResult {
        // Deriving totals from the bin snapshot keeps cumulative rates within [0, 1] during concurrent updates.
        val posSnap = DoubleArray(numBins) { pos[it].load() }
        val negSnap = DoubleArray(numBins) { neg[it].load() }
        var tp = 0.0
        var tn = 0.0
        for (b in 0 until numBins) {
            tp += posSnap[b]
            tn += negSnap[b]
        }
        if (tp <= 0.0 || tn <= 0.0) {
            return AucResult(Double.NaN, tp, tn, posSnap, negSnap, lowerBound, upperBound)
        }
        var cumPos = 0.0
        var cumNeg = 0.0
        var area = 0.0
        var prevFpr = 0.0
        var prevTpr = 0.0
        for (b in numBins - 1 downTo 0) {
            cumPos += posSnap[b]
            cumNeg += negSnap[b]
            val tpr = cumPos / tp
            val fpr = cumNeg / tn
            area += (fpr - prevFpr) * (tpr + prevTpr) / 2.0
            prevFpr = fpr
            prevTpr = tpr
        }
        return AucResult(area, tp, tn, posSnap, negSnap, lowerBound, upperBound)
    }

    override fun validateMerge(values: AucResult) {
        require(values.numBins == numBins) {
            "AUC merge bin count mismatch: this=$numBins, other=${values.numBins}"
        }
        require(values.lowerBound == lowerBound && values.upperBound == upperBound) {
            "AUC merge range mismatch: this=[$lowerBound,$upperBound], " +
                "other=[${values.lowerBound},${values.upperBound}]"
        }
    }

    override fun merge(values: AucResult, timestampNanos: Long) {
        validateMerge(values)
        // Only the bins are folded in; the incoming totals are the sum of its own bins,
        // so they are reconstructed on the next read.
        for (i in 0 until numBins) {
            pos[i].add(values.positives[i])
            neg[i].add(values.negatives[i])
        }
    }

    override fun reset() {
        for (i in 0 until numBins) {
            pos[i].reset()
            neg[i].reset()
        }
    }

    override fun exportState(): AucResult = read()

    override fun validateState(state: StatState) {
        validateMerge(state.requireState<AucResult>(this))
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as AucResult
        for (i in 0 until numBins) {
            pos[i].restore(restored.positives[i])
            neg[i].restore(restored.negatives[i])
        }
    }

    override fun create(concurrency: Concurrency?): AucStat =
        AucStat(numBins, lowerBound, upperBound, concurrency ?: this.concurrency)
}
