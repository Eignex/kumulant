package com.eignex.kumulant.stat.regression.glm

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.RegressionStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireFeatureSize
import com.eignex.kumulant.core.requireMergeFeatureSize
import com.eignex.kumulant.core.requirePositiveFeatureSize
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.schema.expr.ScalarExpr
import com.eignex.kumulant.schema.optimizer.OptimizerSpec
import com.eignex.kumulant.schema.optimizer.Sgd
import com.eignex.kumulant.stat.StatDefaults
import com.eignex.kumulant.stat.regression.Optimizer
import com.eignex.kumulant.stat.regression.exportMoments
import com.eignex.kumulant.stat.regression.gradientFeatures
import com.eignex.kumulant.stat.regression.restoreMoments
import com.eignex.kumulant.stat.regression.validateMoments
import com.eignex.kumulant.stream.serializedLock
import com.eignex.kumulant.stream.welfordLock
import com.eignex.kumulant.stream.welfordMode
import com.eignex.util.concurrent.DoubleCell
import com.eignex.util.concurrent.DoubleCellArray
import com.eignex.util.concurrent.getValue
import com.eignex.util.concurrent.guarded
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.Vector
import com.eignex.util.linalg.forEachStored
import kotlin.math.pow

/**
 * Online generalised linear regression by stochastic gradient descent on the canonical
 * [Link]'s negative log-likelihood plus optional [Penalty]. The cheapest of the
 * multivariate regressors; point estimates only, no posterior, fast updates.
 *
 * The per-coordinate update rule is owned by [optimizer] ([Sgd] /
 * [com.eignex.kumulant.schema.optimizer.Adam]). The bias has its own
 * [biasOptimizer] schedule because the intercept usually wants a different cadence than
 * the coefficients.
 *
 * [Penalty.L1] and [Penalty.L2] require [optimizer] (and [biasOptimizer]) to be [Sgd]; the
 * lazy-update tricks they rely on (Bottou-style multiplicative scaling for L2; cumulative
 * truncated gradient for L1) are SGD-specific. With a non-Sgd optimizer the penalty must
 * be [Penalty.None]; folding L1/L2 into Adam-class updates is left for a future refactor.
 *
 * **Use cases:** high-throughput online regression where point estimates suffice and
 * the per-update cost must stay small. Reach for [DiagonalRegressionStat] when uncertainty
 * is needed; for [BayesianRegressionStat] when the full posterior is needed.
 *
 * **Memory:** O([featureSize]); weights vector, bias, plus optimizer aux state.
 *
 * **Update:** SGD visits stored features, with an occasional full pass to rescale L2
 * coefficients. Adam visits all features because momentum persists at zero gradient.
 *
 * **Concurrency:** Unpenalised [Concurrency.Relaxed] updates use per-slot atomics.
 * Lazy penalties couple every coefficient to shared state and serialise all concurrent
 * updates. [Concurrency.Strict] and [Concurrency.HighWrite] also lock unpenalised updates.
 *
 * @sample com.eignex.kumulant.samples.regressionUpdate
 */
class StochasticRegressionStat(
    override val featureSize: Int,
    /** Per-coordinate update rule for the weight vector. */
    val optimizer: OptimizerSpec = StatDefaults.regressionOptimizer(),
    /** Update rule for the bias scalar. Defaults to [optimizer]. */
    val biasOptimizer: OptimizerSpec = optimizer,
    /** Regularisation applied during the gradient step; requires [Sgd] optimizers. */
    val penalty: Penalty = StatDefaults.regressionPenalty,
    /** Canonical GLM link function; [Link.Identity] gives ordinary least-squares SGD. */
    val link: Link = StatDefaults.regressionLink,
    override val concurrency: Concurrency = Concurrency.None,
) : RegressionStat<StochasticRegressionResult> {

    init {
        requirePositiveFeatureSize(featureSize)
        require(penalty == Penalty.None || (optimizer is Sgd && biasOptimizer is Sgd)) {
            "Penalty.L1 / Penalty.L2 require Sgd optimizers; got optimizer=${optimizer::class.simpleName}"
        }
    }

    // SGD learning-rate schedules for the penalty fast paths.
    private val sgdLearningRate: ScalarExpr? = (optimizer as? Sgd)?.learningRate
    private val sgdBiasRate: ScalarExpr? = (biasOptimizer as? Sgd)?.learningRate

    private val weightOpt: Optimizer = optimizer.materialize(featureSize, concurrency)
    private val biasOpt: Optimizer = biasOptimizer.materialize(1, concurrency)

    private val mode = concurrency.welfordMode()
    private val lock = if (penalty == Penalty.None) concurrency.welfordLock() else concurrency.serializedLock()
    private val weightsCell = mode.newDoubleArray(featureSize)
    private val biasCell = mode.newDouble(0.0)
    private val totalWeightsCell = mode.newDouble(0.0)
    private val stepCell = mode.newLong(0L)
    private val sseCell = mode.newDouble(0.0)

    // Logical w_i = stored[i] * scale.
    private val l2ScaleCell: DoubleCell? = if (penalty is Penalty.L2) mode.newDouble(1.0) else null

    // Logical w_i = softThreshold(stored[i], pendingThreshold - lastApplied[i]).
    private val l1PendingCell: DoubleCell? = if (penalty is Penalty.L1) mode.newDouble(0.0) else null
    private val l1LastApplied: DoubleCellArray? =
        if (penalty is Penalty.L1) mode.newDoubleArray(featureSize) else null

    /** Live view of the running intercept. */
    val bias: Double by biasCell

    /** Live view of the cumulative observation weight folded in. */
    val totalWeights: Double by totalWeightsCell

    /** Live view of the per-observation step counter. */
    val step: Long by stepCell

    /** Live view of the accumulated per-link loss. */
    val sse: Double by sseCell

    private fun effectiveWeight(i: Int): Double = when (penalty) {
        Penalty.None -> weightsCell.load(i)

        is Penalty.L2 -> weightsCell.load(i) * requireL2Scale().load()

        is Penalty.L1 -> {
            val pending = requireL1Pending().load() - requireL1LastApplied().load(i)
            softThreshold(weightsCell.load(i), pending)
        }
    }

    private fun requireL2Scale(): DoubleCell = l2ScaleCell ?: error("l2ScaleCell only under Penalty.L2")
    private fun requireL1Pending(): DoubleCell = l1PendingCell ?: error("l1PendingCell only under Penalty.L1")
    private fun requireL1LastApplied(): DoubleCellArray = l1LastApplied ?: error("l1LastApplied only under Penalty.L1")
    private fun requireSgdLearningRate(): ScalarExpr = sgdLearningRate ?: error("Sgd learning rate required")
    private fun requireSgdBiasRate(): ScalarExpr = sgdBiasRate ?: error("Sgd bias rate required")

    override fun update(x: Vector, y: Double, timestampNanos: Long, weight: Double) {
        x.requireFeatureSize(featureSize)
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            var dot = 0.0
            x.forEachStored { i, v -> dot += effectiveWeight(i) * v }
            val etaPred = biasCell.load() + dot
            val mu = link.invMean(etaPred)
            val negResidual = mu - y

            when (val p = penalty) {
                Penalty.None -> {
                    weightOpt.advance()
                    biasOpt.advance()
                    x.gradientFeatures(optimizer).forEachStored { i, v ->
                        val grad = negResidual * v
                        weightsCell.add(i, weightOpt.computeDelta(i, grad, weight))
                    }
                    biasCell.add(biasOpt.computeDelta(0, negResidual, weight))
                }

                is Penalty.L2 -> {
                    val eta = requireSgdLearningRate().eval((stepCell.load() + 1L).toDouble())
                    val etaBias = requireSgdBiasRate().eval((stepCell.load() + 1L).toDouble())
                    // Compounded over the weight rather than linearised: a weight-w observation is
                    // w unit updates, and 1 - eta*w*lambda goes non-positive on legal caller data.
                    val decay = 1.0 - eta * p.lambda
                    require(decay > 0.0) {
                        "L2 decay factor must stay positive: 1 - eta*lambda = $decay"
                    }
                    val scale = decayWeights(decay.pow(weight))
                    val coeff = -eta * weight * negResidual
                    x.forEachStored { i, v -> weightsCell.add(i, coeff * v / scale) }
                    biasCell.add(-etaBias * weight * negResidual)
                }

                is Penalty.L1 -> {
                    val eta = requireSgdLearningRate().eval((stepCell.load() + 1L).toDouble())
                    val etaBias = requireSgdBiasRate().eval((stepCell.load() + 1L).toDouble())
                    val pending = requireL1Pending().addAndGet(eta * weight * p.lambda)
                    val coeff = -eta * weight * negResidual
                    x.forEachStored { i, v -> applyL1AndStep(i, pending, coeff * v) }
                    biasCell.add(-etaBias * weight * negResidual)
                }
            }
            stepCell.add(1L)
            sseCell.add(link.loss(etaPred, y) * weight)
            totalWeightsCell.add(weight)
        }
    }

    private fun decayWeights(factor: Double): Double {
        val cell = requireL2Scale()
        val scale = cell.load() * factor
        if (scale >= 1e-12) {
            cell.store(scale)
            return scale
        }
        // Fold before dividing the gradient by the scale, which can underflow to zero.
        for (i in 0 until featureSize) weightsCell.store(i, weightsCell.load(i) * scale)
        cell.store(1.0)
        return 1.0
    }

    private fun applyL1AndStep(i: Int, pending: Double, delta: Double) {
        weightsCell.store(i, effectiveWeight(i) + delta)
        requireL1LastApplied().store(i, pending)
    }

    override fun read(timestampNanos: Long): StochasticRegressionResult = lock.guarded {
        val materialised = DoubleArray(featureSize) { effectiveWeight(it) }
        StochasticRegressionResult(
            weights = DenseVector.wrap(materialised),
            bias = biasCell.load(),
            totalWeights = totalWeightsCell.load(),
            step = stepCell.load(),
            link = link,
            sse = sseCell.load(),
        )
    }

    override fun validateMerge(values: StochasticRegressionResult) {
        requireMergeFeatureSize(values.featureSize, featureSize)
    }

    /**
     * Sample-weighted blend of weights and bias. SGD has no second-moment information,
     * so this is an approximation; for principled merges use [BayesianRegressionStat].
     * Step counts add, and the learning-rate schedules continue from the combined step;
     * adaptive optimizer accumulators are not in the snapshot and stay local.
     */
    override fun merge(values: StochasticRegressionResult, timestampNanos: Long) {
        validateMerge(values)
        lock.guarded {
            val w1 = totalWeightsCell.load()
            val w2 = values.totalWeights
            val wNew = w1 + w2
            if (wNew > 0.0) {
                for (i in 0 until featureSize) {
                    val blended = (effectiveWeight(i) * w1 + values.weights[i] * w2) / wNew
                    weightsCell.store(i, blended)
                    l1LastApplied?.store(i, requireL1Pending().load())
                }
                l2ScaleCell?.store(1.0)
                biasCell.store((biasCell.load() * w1 + values.bias * w2) / wNew)
            }
            totalWeightsCell.store(wNew)
            val step = stepCell.addAndGet(values.step)
            weightOpt.resumeAt(step)
            biasOpt.resumeAt(step)
            sseCell.add(values.sse)
        }
    }

    override fun exportState(): StatState = lock.guarded {
        StochasticRegressionState(
            weights = DoubleArray(featureSize) { effectiveWeight(it) },
            bias = biasCell.load(),
            totalWeights = totalWeightsCell.load(),
            step = stepCell.load(),
            link = link,
            sse = sseCell.load(),
            updaterState = weightOpt.exportMoments() + biasOpt.exportMoments(),
        )
    }

    override fun validateState(state: StatState) {
        val restored = state.requireState<StochasticRegressionState>(this)
        requireMergeFeatureSize(restored.weights.size, featureSize)
        require(restored.link == link) { "StochasticRegressionStat state link ${restored.link} does not match $link" }
        val split = weightOpt.exportMoments().size
        require(restored.updaterState.size >= split) { "StochasticRegressionStat state lacks optimizer moments" }
        weightOpt.validateMoments(restored.updaterState.subList(0, split))
        biasOpt.validateMoments(restored.updaterState.subList(split, restored.updaterState.size))
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as StochasticRegressionState
        lock.guarded {
            for (i in 0 until featureSize) {
                weightsCell.store(i, restored.weights[i])
                l1LastApplied?.store(i, 0.0)
            }
            l2ScaleCell?.store(1.0)
            l1PendingCell?.store(0.0)
            biasCell.store(restored.bias)
            totalWeightsCell.store(restored.totalWeights)
            stepCell.store(restored.step)
            sseCell.store(restored.sse)
            val split = weightOpt.exportMoments().size
            weightOpt.restoreMoments(restored.updaterState.subList(0, split), restored.step)
            biasOpt.restoreMoments(restored.updaterState.subList(split, restored.updaterState.size), restored.step)
        }
    }

    override fun reset() = lock.guarded {
        for (i in 0 until featureSize) {
            weightsCell.store(i, 0.0)
            l1LastApplied?.store(i, 0.0)
        }
        l2ScaleCell?.store(1.0)
        l1PendingCell?.store(0.0)
        biasCell.store(0.0)
        totalWeightsCell.store(0.0)
        stepCell.store(0L)
        sseCell.store(0.0)
        weightOpt.reset()
        biasOpt.reset()
    }

    override fun create(concurrency: Concurrency?) =
        StochasticRegressionStat(featureSize, optimizer, biasOptimizer, penalty, link, concurrency ?: this.concurrency)
}
