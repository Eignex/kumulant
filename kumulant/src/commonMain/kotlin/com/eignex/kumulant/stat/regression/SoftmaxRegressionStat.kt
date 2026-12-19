package com.eignex.kumulant.stat.regression

import com.eignex.koblas.koblas
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.HasObservationCount
import com.eignex.kumulant.core.RegressionStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.asClassLabel
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireAtLeastTwoClasses
import com.eignex.kumulant.core.requireFeatureSize
import com.eignex.kumulant.core.requirePositiveFeatureSize
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.math.PROBABILITY_FLOOR
import com.eignex.kumulant.math.softmaxInPlace
import com.eignex.kumulant.schema.optimizer.OptimizerSpec
import com.eignex.kumulant.stat.StatDefaults
import com.eignex.kumulant.stream.welfordLock
import com.eignex.kumulant.stream.welfordMode
import com.eignex.util.arrays.argMaxOf
import com.eignex.util.concurrent.DoubleCell
import com.eignex.util.concurrent.DoubleCellArray
import com.eignex.util.concurrent.getValue
import com.eignex.util.concurrent.guarded
import com.eignex.util.linalg.DenseMatrix
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.Vector
import com.eignex.util.linalg.forEachStored
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.math.ln

/**
 * Snapshot from [SoftmaxRegressionStat]: per-class linear-model parameters plus
 * cumulative bookkeeping. The K-by-p [weights] matrix and length-K [biases] vector
 * define the linear predictors `eta[k] = biases[k] + weights[k] . x`; the predicted
 * class probability is the softmax over the K logits.
 */
data class SoftmaxRegressionResult(
    /** Number of input features (columns of [weights]). */
    val featureSize: Int,
    /** Number of classes (rows of [weights] and length of [biases]). */
    val numClasses: Int,
    /** K-by-p weight matrix; `weights[k][i]` is the coefficient on feature `i` for class `k`. */
    val weights: DenseMatrix,
    /** Per-class intercept; length [numClasses]. */
    val biases: DenseVector,
    override val totalWeights: Double,
    /** Number of `update` calls absorbed. */
    val step: Long,
    /** Accumulated weighted negative log-likelihood (cross-entropy) over the stream. */
    val crossEntropy: Double,
) : HasObservationCount {
    init {
        require(weights.rows == numClasses && weights.cols == featureSize) {
            "weights must be ${numClasses}x$featureSize; got ${weights.rows}x${weights.cols}"
        }
        require(biases.size == numClasses) { "biases must have length $numClasses; got ${biases.size}" }
    }

    /** Linear predictor for class [k]: `biases[k] + weights[k] . x`. */
    fun logit(x: Vector, k: Int): Double {
        x.requireFeatureSize(featureSize)
        var s = biases[k]
        // Walk what x stores rather than every feature index. Reading a sparse x position by
        // position binary-searches its stored indices on each one, so a handful of nonzeros would
        // cost featureSize searches; an unstored position contributes nothing to the sum anyway.
        x.forEachStored { i, v -> s += weights[k, i] * v }
        return s
    }

    /** Writes the per-class logits for [x] into [destination]. */
    fun logitsInto(x: Vector, destination: DoubleArray) {
        x.requireFeatureSize(featureSize)
        require(destination.size == numClasses) {
            "destination size ${destination.size} must match numClasses $numClasses"
        }
        if (x is DenseVector) {
            koblas.gemv(
                numClasses, featureSize, 1.0, weights.values, x.values, 0.0, destination,
                aOffset = weights.offset, lda = weights.leadingDimension,
                xOffset = x.offset, xStride = x.stride,
            )
        } else {
            // A sparse or custom x has no increment to hand a library, and walking what it stores beats
            // materialising a dense copy of it per call.
            destination.fill(0.0)
            x.forEachStored { column, value ->
                if (value != 0.0) {
                    koblas.axpy(
                        numClasses, value, weights.values, destination,
                        xOffset = weights.offset + column * weights.leadingDimension,
                    )
                }
            }
        }
        koblas.axpy(numClasses, 1.0, biases.values, destination, xOffset = biases.offset, xStride = biases.stride)
    }

    /** Softmax probabilities across all classes for [x]; length [numClasses]. */
    fun probabilities(x: Vector): DoubleArray = DoubleArray(numClasses).also { probabilitiesInto(x, it) }

    /** Writes softmax probabilities for [x] into caller-owned [destination]. */
    fun probabilitiesInto(x: Vector, destination: DoubleArray) {
        logitsInto(x, destination)
        destination.softmaxInPlace()
    }

    /**
     * Finds the argmax for [x].
     *
     * All [numClasses] logits come from one pass over [x] rather than a pass per class. Scoring a
     * class at a time re-reads the whole context K times, and on a sparse [x] each of those reads
     * is a search through its stored indices. The single pass costs one length-[numClasses] buffer,
     * which is the cheaper side of that trade.
     */
    fun predict(x: Vector): Int {
        val logits = DoubleArray(numClasses)
        logitsInto(x, logits)
        return argMaxOf(numClasses) { logits[it] }
    }
}

/** State of a [SoftmaxRegressionStat]: its model and the moments its optimizers carry. */
@Serializable
@SerialName("SoftmaxRegressionState")
internal data class SoftmaxRegressionState(
    val featureSize: Int,
    val numClasses: Int,
    val weights: DoubleArray,
    val biases: DoubleArray,
    val totalWeights: Double,
    val step: Long,
    val crossEntropy: Double,
    /** Each class's weight optimizer moments in class order, then the bias optimizer's. */
    val updaterState: List<DoubleArray>,
) : StatState {
    override fun equals(other: Any?): Boolean = other is SoftmaxRegressionState &&
        featureSize == other.featureSize &&
        numClasses == other.numClasses &&
        weights.contentEquals(other.weights) &&
        biases.contentEquals(other.biases) &&
        totalWeights == other.totalWeights &&
        step == other.step &&
        crossEntropy == other.crossEntropy &&
        updaterState.size == other.updaterState.size &&
        updaterState.indices.all { updaterState[it].contentEquals(other.updaterState[it]) }

    override fun hashCode(): Int {
        var result = featureSize
        result = 31 * result + numClasses
        result = 31 * result + weights.contentHashCode()
        result = 31 * result + biases.contentHashCode()
        result = 31 * result + totalWeights.hashCode()
        result = 31 * result + step.hashCode()
        result = 31 * result + crossEntropy.hashCode()
        for (moment in updaterState) result = 31 * result + moment.contentHashCode()
        return result
    }
}

/**
 * Online multinomial logistic regression by stochastic gradient descent on the
 * softmax cross-entropy loss. Generalises [com.eignex.kumulant.stat.regression.glm.StochasticRegressionStat]
 * with `Link.Logit` from binary to K-way classification.
 *
 * Update step per observation (true class `c = y.toInt()`):
 *  ```
 *  p[k]      = softmax(W[k] . x + b[k])
 *  grad[k]i  = (p[k] - 1[k == c]) * x[i]    // per-coordinate gradient
 *  W[k]i    += optimizer.computeDelta(k, i, grad[k]i, weight)
 *  b[k]     += biasOptimizer.computeDelta(k, p[k] - 1[k == c], weight)
 *  ```
 *
 * One [OptimizerSpec] is materialised per class for the weight matrix; bias
 * is a single optimizer over `numClasses` slots.
 *
 * **Use cases:** K-way online classification with calibrated probabilities; the
 * discriminative counterpart to [GaussianNaiveBayesStat].
 *
 * **Memory:** O([numClasses] * [featureSize]) for weights + per-optimizer aux
 * state, plus a reusable length-[numClasses] logit buffer held for the life of
 * the stat under every level but [Concurrency.Relaxed].
 *
 * **Update:** O([numClasses] * nnz(x)) per observation.
 *
 * **Concurrency:** Welford-locked; the optimizer aux state honours the same
 * [Concurrency] passed in. The per-observation logit buffer is owned per stat
 * and guarded by that lock, so a [Concurrency.None] stat updated from two
 * threads can fail inside the linear-algebra layer rather than only drift.
 * [Concurrency.Relaxed] holds no buffer and allocates per update, because its
 * lock is a no-op and racing writers there must drift rather than throw.
 */
class SoftmaxRegressionStat(
    override val featureSize: Int,
    /** Number of classes; the input `y` must round to `[0, numClasses)`. */
    val numClasses: Int,
    /** Per-class weight-matrix optimizer; one instance is materialised per class. */
    val optimizer: OptimizerSpec = StatDefaults.regressionOptimizer(),
    /** Bias optimizer, materialised once over `numClasses` slots. Defaults to [optimizer]. */
    val biasOptimizer: OptimizerSpec = optimizer,
    override val concurrency: Concurrency = Concurrency.None,
) : RegressionStat<SoftmaxRegressionResult> {

    init {
        requirePositiveFeatureSize(featureSize)
        requireAtLeastTwoClasses(numClasses)
    }

    private val mode = concurrency.welfordMode()
    private val lock = concurrency.welfordLock()

    // Buffer is shared only under serial use or a real update lock; racing writers allocate per call.
    private val logitBuffer: DoubleArray? = if (concurrency != Concurrency.Relaxed) DoubleArray(numClasses) else null

    // Flat row-major K x p layout: weightsCell[k * p + i].
    private val weightsCell: DoubleCellArray = mode.newDoubleArray(numClasses * featureSize)
    private val biasCell: DoubleCellArray = mode.newDoubleArray(numClasses)
    private val totalWeightsCell: DoubleCell = mode.newDouble(0.0)
    private val stepCell = mode.newLong(0L)
    private val crossEntropyCell: DoubleCell = mode.newDouble(0.0)

    private val weightOptimizers: Array<Optimizer> = Array(numClasses) {
        optimizer.materialize(featureSize, concurrency)
    }
    private val biasOpt: Optimizer = biasOptimizer.materialize(numClasses, concurrency)

    /** Live view of the cumulative observation weight folded in. */
    val totalWeights: Double by totalWeightsCell

    /** Live view of the per-observation step counter. */
    val step: Long by stepCell

    /** Live view of the accumulated weighted cross-entropy. */
    val crossEntropy: Double by crossEntropyCell

    override fun update(x: Vector, y: Double, timestampNanos: Long, weight: Double) {
        x.requireFeatureSize(featureSize)
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            // See asClassLabel on why an exact integer is required.
            val c = y.asClassLabel(numClasses)
            if (c < 0) return@guarded
            stepCell.addAndGet(1L)

            // Softmax over current logits.
            val etas = logitBuffer ?: DoubleArray(numClasses)
            for (k in 0 until numClasses) {
                var dot = biasCell.load(k)
                x.forEachStored { i, v -> dot += weightsCell.load(k * featureSize + i) * v }
                etas[k] = dot
            }
            // Probabilities live in etas[] from here on. A false return means every exponential
            // underflowed, so there is no distribution to take a gradient against.
            if (!etas.softmaxInPlace()) return@guarded
            val logProbC = ln(etas[c].coerceAtLeast(PROBABILITY_FLOOR))
            crossEntropyCell.add(-logProbC * weight)

            biasOpt.advance()
            for (k in 0 until numClasses) weightOptimizers[k].advance()

            for (k in 0 until numClasses) {
                val target = if (k == c) 1.0 else 0.0
                val dEta = etas[k] - target
                val opt = weightOptimizers[k]
                x.forEachStored { i, v ->
                    val grad = dEta * v
                    weightsCell.add(k * featureSize + i, opt.computeDelta(i, grad, weight))
                }
                biasCell.add(k, biasOpt.computeDelta(k, dEta, weight))
            }
            totalWeightsCell.add(weight)
        }
    }

    override fun read(timestampNanos: Long): SoftmaxRegressionResult = lock.guarded {
        val w = DoubleArray(numClasses * featureSize) { index ->
            val row = index % numClasses
            val column = index / numClasses
            weightsCell.load(row * featureSize + column)
        }
        val b = DoubleArray(numClasses) { biasCell.load(it) }
        SoftmaxRegressionResult(
            featureSize = featureSize,
            numClasses = numClasses,
            weights = DenseMatrix.wrap(numClasses, featureSize, w),
            biases = DenseVector.wrap(b),
            totalWeights = totalWeightsCell.load(),
            step = stepCell.load(),
            crossEntropy = crossEntropyCell.load(),
        )
    }

    override fun validateMerge(values: SoftmaxRegressionResult) {
        require(values.featureSize == featureSize && values.numClasses == numClasses) {
            "merge: shape mismatch (${values.numClasses}x${values.featureSize}) vs (${numClasses}x$featureSize)"
        }
    }

    override fun merge(values: SoftmaxRegressionResult, timestampNanos: Long) {
        validateMerge(values)
        lock.guarded {
            val w1 = totalWeightsCell.load()
            val w2 = values.totalWeights
            val wNew = w1 + w2
            if (wNew > 0.0) {
                for (k in 0 until numClasses) {
                    for (i in 0 until featureSize) {
                        val mine = weightsCell.load(k * featureSize + i)
                        val theirs = values.weights[k, i]
                        weightsCell.store(k * featureSize + i, (mine * w1 + theirs * w2) / wNew)
                    }
                    biasCell.store(k, (biasCell.load(k) * w1 + values.biases[k] * w2) / wNew)
                }
            }
            totalWeightsCell.store(wNew)
            val step = stepCell.addAndGet(values.step)
            biasOpt.resumeAt(step)
            for (opt in weightOptimizers) opt.resumeAt(step)
            crossEntropyCell.add(values.crossEntropy)
        }
    }

    private val optimizers: List<Optimizer> get() = weightOptimizers.asList() + biasOpt

    override fun exportState(): StatState = lock.guarded {
        SoftmaxRegressionState(
            featureSize = featureSize,
            numClasses = numClasses,
            weights = DoubleArray(numClasses * featureSize) { weightsCell.load(it) },
            biases = DoubleArray(numClasses) { biasCell.load(it) },
            totalWeights = totalWeightsCell.load(),
            step = stepCell.load(),
            crossEntropy = crossEntropyCell.load(),
            updaterState = optimizers.flatMap { it.exportMoments() },
        )
    }

    override fun validateState(state: StatState) {
        val restored = state.requireState<SoftmaxRegressionState>(this)
        require(restored.featureSize == featureSize && restored.numClasses == numClasses) {
            "merge: shape mismatch (${restored.numClasses}x${restored.featureSize}) vs (${numClasses}x$featureSize)"
        }
        require(restored.weights.size == numClasses * featureSize) {
            "SoftmaxRegressionStat state weights has ${restored.weights.size} entries, " +
                "expected ${numClasses * featureSize}"
        }
        require(restored.biases.size == numClasses) {
            "SoftmaxRegressionStat state biases has ${restored.biases.size} entries, expected $numClasses"
        }
        val perOptimizer = optimizers.map { it.exportMoments().size }
        require(restored.updaterState.size == perOptimizer.sum()) {
            "SoftmaxRegressionStat state holds ${restored.updaterState.size} optimizer moments, " +
                "expected ${perOptimizer.sum()}"
        }
        var offset = 0
        for ((opt, size) in optimizers.zip(perOptimizer)) {
            opt.validateMoments(restored.updaterState.subList(offset, offset + size))
            offset += size
        }
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as SoftmaxRegressionState
        lock.guarded {
            for (i in restored.weights.indices) weightsCell.store(i, restored.weights[i])
            for (k in 0 until numClasses) biasCell.store(k, restored.biases[k])
            totalWeightsCell.store(restored.totalWeights)
            stepCell.store(restored.step)
            crossEntropyCell.store(restored.crossEntropy)
            var offset = 0
            for (opt in optimizers) {
                val size = opt.exportMoments().size
                opt.restoreMoments(restored.updaterState.subList(offset, offset + size), restored.step)
                offset += size
            }
        }
    }

    override fun reset() = lock.guarded {
        for (i in 0 until numClasses * featureSize) weightsCell.store(i, 0.0)
        for (k in 0 until numClasses) biasCell.store(k, 0.0)
        totalWeightsCell.store(0.0)
        stepCell.store(0L)
        crossEntropyCell.store(0.0)
        for (opt in weightOptimizers) opt.reset()
        biasOpt.reset()
    }

    override fun create(concurrency: Concurrency?) =
        SoftmaxRegressionStat(featureSize, numClasses, optimizer, biasOptimizer, concurrency ?: this.concurrency)
}
