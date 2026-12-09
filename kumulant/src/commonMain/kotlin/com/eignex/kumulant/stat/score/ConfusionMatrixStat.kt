package com.eignex.kumulant.stat.score

import com.eignex.koblas.DenseVector
import com.eignex.koblas.koblas
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.PairedStat
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.asClassLabel
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requireAtLeastTwoClasses
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.ResettableDoubleCounter
import com.eignex.kumulant.stream.resettableMode
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.math.sqrt

/**
 * Snapshot of a weighted K-by-K confusion matrix indexed as `counts[predicted][truth]`.
 *
 * Exposes the family of confusion-matrix metrics as derived getters: per-class
 * precision/recall/F1, macro and micro averages, accuracy, and Matthews
 * correlation coefficient (defined for any K). Empty rows or columns yield 0
 * for the corresponding rate rather than NaN, which keeps macro averages
 * well-defined while a stream is warming up.
 */
@Serializable
@SerialName("ConfusionMatrixResult")
data class ConfusionMatrixResult(
    /** Number of classes. */
    val numClasses: Int,
    /** Row-major `numClasses * numClasses` weights: `counts[pred * numClasses + truth]`. */
    val counts: DoubleArray,
) : Result,
    StatState {

    init {
        requireConfusionMatrixClasses(numClasses)
        require(counts.size == numClasses * numClasses) {
            "counts must be numClasses^2 = ${numClasses * numClasses}; got ${counts.size}"
        }
    }

    /** `counts[pred][truth]`. */
    fun count(predicted: Int, truth: Int): Double = counts[predicted * numClasses + truth]

    /** Total weight across all cells. */
    val totalWeights: Double get() = koblas.sum(DenseVector.wrap(counts))

    /** Sum of the diagonal (correctly classified weight). */
    val correct: Double get() = koblas.sum(DenseVector.wrap(counts, 0, numClasses, numClasses + 1))

    /** Fraction of correctly classified weight; 0 on an empty stream. */
    val accuracy: Double get() = totalWeights.let { if (it > 0.0) correct / it else 0.0 }

    /** Predicted-class total: weight of all rows where prediction = [c]. */
    fun predictedTotal(c: Int): Double = koblas.sum(DenseVector.wrap(counts, c * numClasses, numClasses))

    /** True-class total: weight of all columns where truth = [c]. */
    fun actualTotal(c: Int): Double = koblas.sum(DenseVector.wrap(counts, c, numClasses, numClasses))

    /** Per-class precision: `TP / (TP + FP)`; 0 when no predictions for class [c]. */
    fun precision(c: Int): Double {
        val pt = predictedTotal(c)
        return if (pt > 0.0) count(c, c) / pt else 0.0
    }

    /** Per-class recall: `TP / (TP + FN)`; 0 when no truth observations for class [c]. */
    fun recall(c: Int): Double {
        val at = actualTotal(c)
        return if (at > 0.0) count(c, c) / at else 0.0
    }

    /** Per-class F1: harmonic mean of precision and recall; 0 when both are 0. */
    fun f1(c: Int): Double {
        val p = precision(c)
        val r = recall(c)
        val s = p + r
        return if (s > 0.0) 2.0 * p * r / s else 0.0
    }

    /** Macro precision: unweighted mean of per-class precision. */
    val macroPrecision: Double get() {
        var s = 0.0
        for (c in 0 until numClasses) s += precision(c)
        return s / numClasses
    }

    /** Macro recall: unweighted mean of per-class recall. */
    val macroRecall: Double get() {
        var s = 0.0
        for (c in 0 until numClasses) s += recall(c)
        return s / numClasses
    }

    /** Macro F1: unweighted mean of per-class F1. */
    val macroF1: Double get() {
        var s = 0.0
        for (c in 0 until numClasses) s += f1(c)
        return s / numClasses
    }

    /**
     * Matthews correlation coefficient generalised to K classes (Gorodkin 2004).
     * Returns 0 when either margin is degenerate.
     */
    val mcc: Double get() {
        val n = totalWeights
        if (n <= 0.0) return 0.0
        val tk = DoubleArray(numClasses) { actualTotal(it) }
        val pk = DoubleArray(numClasses) { predictedTotal(it) }
        val numerator = correct * n - koblas.dot(
            DenseVector.wrap(tk, 0, numClasses),
            DenseVector.wrap(pk, 0, numClasses),
        )
        val sumPk2 = koblas.dot(DenseVector.wrap(pk, 0, numClasses), DenseVector.wrap(pk, 0, numClasses))
        val sumTk2 = koblas.dot(DenseVector.wrap(tk, 0, numClasses), DenseVector.wrap(tk, 0, numClasses))
        val denom = sqrt((n * n - sumPk2) * (n * n - sumTk2))
        return if (denom > 0.0) numerator / denom else 0.0
    }

    override fun equals(other: Any?): Boolean = other is ConfusionMatrixResult &&
        numClasses == other.numClasses && counts.contentEquals(other.counts)

    override fun hashCode(): Int = 31 * numClasses + counts.contentHashCode()
}

/**
 * Streaming K-by-K confusion matrix over paired `(predictedClass, trueClass)`
 * observations. Class indices are resolved by [asClassLabel]; pairs naming anything
 * outside `[0, numClasses)` are ignored.
 *
 * **Use cases:** online classifier evaluation; the metric getters on
 * [ConfusionMatrixResult] give accuracy, per-class P/R/F1, macro F1, and MCC.
 *
 * **Memory:** O([numClasses]^2) striped atomic cells.
 *
 * **Update:** O(1) per pair (one cell increment).
 *
 * **Concurrency:** Independent striped atomic adds on a single cell per
 * update; lock-free and exact under every [Concurrency] level.
 */
class ConfusionMatrixStat(
    /** Number of classes; class indices are `[0, numClasses)`. */
    val numClasses: Int,
    override val concurrency: Concurrency = Concurrency.None,
) : PairedStat<ConfusionMatrixResult> {

    init {
        requireConfusionMatrixClasses(numClasses)
    }

    private val mode = concurrency.resettableMode()
    private val cells: Array<ResettableDoubleCounter> = Array(numClasses * numClasses) { mode.newDouble(0.0) }

    override fun update(x: Double, y: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        // asClassLabel rejects a NaN via its own round-trip, so no separate NaN guard is needed.
        // AccuracyStat shares it, which is what makes the two agree on which observations count.
        val p = x.asClassLabel(numClasses)
        val t = y.asClassLabel(numClasses)
        if (p < 0 || t < 0) return
        cells[p * numClasses + t].add(weight)
    }

    override fun read(timestampNanos: Long) = ConfusionMatrixResult(
        numClasses,
        DoubleArray(cells.size) { cells[it].load() },
    )

    override fun validateMerge(values: ConfusionMatrixResult) {
        require(values.numClasses == numClasses) {
            "numClasses mismatch on merge: this=$numClasses, other=${values.numClasses}"
        }
    }

    override fun merge(values: ConfusionMatrixResult, timestampNanos: Long) {
        validateMerge(values)
        for (i in cells.indices) cells[i].add(values.counts[i])
    }

    override fun reset() {
        for (c in cells) c.reset()
    }

    override fun exportState(): ConfusionMatrixResult = read()

    override fun validateState(state: StatState) {
        validateMerge(state.requireState<ConfusionMatrixResult>(this))
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as ConfusionMatrixResult
        for (i in cells.indices) cells[i].restore(restored.counts[i])
    }

    override fun create(concurrency: Concurrency?) = ConfusionMatrixStat(numClasses, concurrency ?: this.concurrency)
}

// The square matrix is indexed with Int arithmetic, so numClasses^2 must not overflow it.
private const val MAX_CONFUSION_MATRIX_CLASSES = 46_340

private fun requireConfusionMatrixClasses(numClasses: Int) {
    requireAtLeastTwoClasses(numClasses)
    require(numClasses <= MAX_CONFUSION_MATRIX_CLASSES) {
        "numClasses must be <= $MAX_CONFUSION_MATRIX_CLASSES; got $numClasses"
    }
}
