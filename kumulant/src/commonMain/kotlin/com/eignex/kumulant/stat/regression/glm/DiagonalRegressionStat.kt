package com.eignex.kumulant.stat.regression.glm

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.RegressionStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.dot
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireFeatureSize
import com.eignex.kumulant.core.requireMergeFeatureSize
import com.eignex.kumulant.core.requirePositiveFeatureSize
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.schema.expr.ScalarExpr
import com.eignex.kumulant.stat.StatDefaults
import com.eignex.kumulant.stream.serializedLock
import com.eignex.util.concurrent.guarded
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.Vector
import com.eignex.util.linalg.forEachStored

/**
 * Generalised linear regression with a *factorised* Gaussian posterior - each
 * coefficient gets its own running precision, but cross-coefficient correlations
 * are dropped.
 *
 * Update rule (Newton-style with diagonal Hessian, canonical [Link]):
 *  ```
 *  eta               = bias + Sum w_i * x_i
 *  mu                = link.invMean(eta)
 *  curvature         = link.curvature(eta)
 *  precision_i      += weight * curvature * x_i^2
 *  w_i              -= eta_t(step) * weight * grad_i / precision_i
 *  biasPrecision    += weight * curvature
 *  bias             += eta_t(step) * weight * (y - mu) / biasPrecision
 *  ```
 * where `grad_i = (mu - y) * x_i` plus any [penalty]-specific term. Reduces to the
 * Gaussian / MSE case when `link = Link.Identity` (then `curvature = 1`, `mu = eta`).
 *
 * Posterior samples are independent per coordinate: `w_i ~ N(weights[i], 1/precision[i])`.
 *
 * Sparse-aware: precision and weight updates only fire where `x_i != 0` (matching the
 * diagonal-Hessian semantics; coordinates absent from this observation contribute no
 * curvature). Penalty handling:
 *  - [Penalty.None]: no regularisation.
 *  - [Penalty.L2]: `grad_i += lambda * w_i` on touched coords (coordinate-descent style).
 *  - [Penalty.L1]: proximal soft-thresholding on touched coords after the gradient step,
 *    threshold scaled by `eta * weight * lambda / precision_i`.
 *
 * **Use cases:** high-dimensional online regression where marginal posteriors
 * suffice (per-coordinate uncertainty without joint covariance); sparse
 * feature spaces, click-prediction style models. Reach for
 * [BayesianRegressionStat] when feature correlations matter; for
 * [StochasticRegressionStat] when SGD's even-cheaper per-update cost is
 * required.
 *
 * **Memory:** O([featureSize]); weights + per-coord precisions + bias pair.
 *
 * **Update:** O(nnz(x)) per observation; sparse-aware over the touched
 * coordinates of `x` rather than the full feature width.
 *
 * **Concurrency:** Body serialised by an internal lock under any concurrent
 * [Concurrency] level (no-op under [Concurrency.None]). Exact under every
 * level up to floating-point reorder ULPs.
 */
class DiagonalRegressionStat(
    override val featureSize: Int,
    /** Initial per-coordinate precision (inverse variance) seeded into every weight. */
    val priorPrecision: Double = StatDefaults.DIAGONAL_REGRESSION_PRIOR_PRECISION,
    /** Per-step learning-rate schedule applied to coefficient updates. */
    val learningRate: ScalarExpr = StatDefaults.diagonalLearningRate(),
    /** Regularisation applied during the gradient step; defaults to plain Newton-SGD. */
    val penalty: Penalty = StatDefaults.regressionPenalty,
    /** Canonical GLM link; [Link.Identity] is the classical Gaussian factorised posterior. */
    val link: Link = StatDefaults.regressionLink,
    override val concurrency: Concurrency = Concurrency.None,
) : RegressionStat<DiagonalRegressionResult> {

    init {
        requirePositiveFeatureSize(featureSize)
        require(priorPrecision > 0.0) { "priorPrecision must be positive, got $priorPrecision" }
    }

    private val lock = concurrency.serializedLock()
    private val weights = DoubleArray(featureSize)
    private val precision = DoubleArray(featureSize) { priorPrecision }
    private var bias: Double = 0.0
    private var biasPrecision: Double = priorPrecision
    private var totalWeights: Double = 0.0
    private var step: Long = 0L
    private var sse: Double = 0.0

    override fun update(x: Vector, y: Double, timestampNanos: Long, weight: Double) {
        x.requireFeatureSize(featureSize)
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            step++
            val eta = learningRate.eval(step.toDouble())

            val etaPred = bias + (x dot DenseVector.wrap(weights))
            val mu = link.invMean(etaPred)
            val negResidual = mu - y
            val curvature = link.curvature(etaPred)
            sse += link.loss(etaPred, y) * weight

            // Diagonal Hessian update: only coordinates stored in x see curvature this round.
            when (val p = penalty) {
                Penalty.None -> x.forEachStored { i, v ->
                    precision[i] += weight * curvature * v * v
                    weights[i] -= eta * weight * (negResidual * v) / precision[i]
                }

                is Penalty.L2 -> x.forEachStored { i, v ->
                    precision[i] += weight * curvature * v * v
                    val grad = negResidual * v + p.lambda * weights[i]
                    weights[i] -= eta * weight * grad / precision[i]
                }

                is Penalty.L1 -> x.forEachStored { i, v ->
                    precision[i] += weight * curvature * v * v
                    weights[i] -= eta * weight * (negResidual * v) / precision[i]
                    val threshold = eta * weight * p.lambda / precision[i]
                    weights[i] = softThreshold(weights[i], threshold)
                }
            }
            biasPrecision += weight * curvature
            bias -= eta * weight * negResidual / biasPrecision
            totalWeights += weight
        }
    }

    override fun read(timestampNanos: Long): DiagonalRegressionResult = lock.guarded {
        DiagonalRegressionResult(
            weights = DenseVector.wrap(weights.copyOf()),
            bias = bias,
            biasPrecision = biasPrecision,
            totalWeights = totalWeights,
            step = step,
            precision = DenseVector.wrap(precision.copyOf()),
            link = link,
            sse = sse,
        )
    }

    override fun validateMerge(values: DiagonalRegressionResult) {
        requireMergeFeatureSize(values.featureSize, featureSize)
    }

    /**
     * Coefficient-wise precision-weighted combine (the standard formula for
     * independent normals). Cross-feature correlations are dropped, consistent
     * with the diagonal model.
     */
    override fun merge(values: DiagonalRegressionResult, timestampNanos: Long) {
        validateMerge(values)
        lock.guarded {
            // Subtract one prior precision so pooled replicas retain a single prior.
            // The zero prior mean contributes nothing to the information vector.
            for (i in 0 until featureSize) {
                val p1 = precision[i]
                val p2 = values.precision[i]
                val pNew = p1 + p2 - priorPrecision
                if (pNew > 0.0) {
                    weights[i] = (weights[i] * p1 + values.weights[i] * p2) / pNew
                    precision[i] = pNew
                }
            }
            val bp = biasPrecision + values.biasPrecision - priorPrecision
            if (bp > 0.0) {
                bias = (bias * biasPrecision + values.bias * values.biasPrecision) / bp
                biasPrecision = bp
            }
            totalWeights += values.totalWeights
            step += values.step
            sse += values.sse
        }
    }

    override fun exportState(): StatState = lock.guarded {
        DiagonalRegressionState(
            weights = weights.copyOf(),
            bias = bias,
            biasPrecision = biasPrecision,
            totalWeights = totalWeights,
            step = step,
            precision = precision.copyOf(),
            link = link,
            sse = sse,
        )
    }

    override fun validateState(state: StatState) {
        val restored = state.requireState<DiagonalRegressionState>(this)
        requireMergeFeatureSize(restored.weights.size, featureSize)
        require(restored.precision.size == featureSize) {
            "DiagonalRegressionStat state precision has size ${restored.precision.size}, expected $featureSize"
        }
        require(restored.link == link) { "DiagonalRegressionStat state link ${restored.link} does not match $link" }
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as DiagonalRegressionState
        lock.guarded {
            restored.weights.copyInto(weights)
            restored.precision.copyInto(precision)
            bias = restored.bias
            biasPrecision = restored.biasPrecision
            totalWeights = restored.totalWeights
            step = restored.step
            sse = restored.sse
        }
    }

    override fun reset() = lock.guarded {
        for (i in 0 until featureSize) {
            weights[i] = 0.0
            precision[i] = priorPrecision
        }
        bias = 0.0
        biasPrecision = priorPrecision
        totalWeights = 0.0
        step = 0L
        sse = 0.0
    }

    override fun create(concurrency: Concurrency?) = DiagonalRegressionStat(
        featureSize,
        priorPrecision,
        learningRate,
        penalty,
        link,
        concurrency ?: this.concurrency,
    )
}
