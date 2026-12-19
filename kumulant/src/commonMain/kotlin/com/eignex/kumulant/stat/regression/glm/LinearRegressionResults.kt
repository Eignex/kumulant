package com.eignex.kumulant.stat.regression.glm

import com.eignex.kumulant.core.HasLinearModel
import com.eignex.kumulant.core.HasRegression
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.dot
import com.eignex.kumulant.core.requireFeatureSize
import com.eignex.kumulant.math.choleskyInverse
import com.eignex.kumulant.math.choleskyInvertInto
import com.eignex.util.linalg.DenseMatrix
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.Vector
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * Common shape across multivariate-x linear regression snapshots.
 *
 * Concrete subtypes add uncertainty quantification:
 *  - [StochasticRegressionResult]: point estimates only.
 *  - [DiagonalRegressionResult]: per-coefficient precision (factorised posterior).
 *  - [PrecisionRegressionResult]: full posterior as the Cholesky factor of its precision.
 *
 * Regression error metrics from [HasRegression] become meaningful once [sse] is tracked;
 * implementations that don't accumulate it return `0.0`.
 */
sealed interface LinearRegressionResult :
    Result,
    HasLinearModel,
    HasRegression {
    override val weights: Vector

    override val bias: Double

    override val totalWeights: Double

    /** Number of [com.eignex.kumulant.core.RegressionStat.update] calls absorbed; useful
     *  as a bookkeeping counter for learning-rate decay or retraining cadence. */
    val step: Long

    /** Canonical link applied at prediction time; the stored [weights] and [bias] live
     *  in the linear-predictor space, [predict] returns the link-mapped mean. */
    val link: Link

    /** Linear predictor `eta = bias + x . weights`, before the inverse link. */
    fun linearPredictor(x: Vector): Double {
        x.requireFeatureSize(weights.size)
        return bias + (x dot weights)
    }

    /** Mean response: `link.invMean(linearPredictor(x))`. For [Link.Identity] this is
     *  the linear predictor itself, matching plain linear regression. */
    override fun predict(x: Vector): Double = link.invMean(linearPredictor(x))
}

/** SGD weight estimates with no posterior. Cheap, no uncertainty quantification.
 *  [sse] carries the accumulated per-link loss; for [Link.Identity] this is the
 *  classical SSE, for [Link.Logit] / [Link.Log] it is the negative
 *  log-likelihood up to response-only constants. [HasRegression.mse] / [HasRegression.rmse] / [HasRegression.rSquared]
 *  are only natural under Identity. */
data class StochasticRegressionResult(
    override val weights: DenseVector,
    override val bias: Double,
    override val totalWeights: Double,
    override val step: Long,
    override val link: Link = Link.Identity,
    override val sse: Double = 0.0,
) : LinearRegressionResult

/**
 * Factorised posterior: each coefficient has its own precision (= 1/variance) but
 * coefficients are assumed independent. Cheap to maintain and sample from; ignores
 * correlations between features.
 */
data class DiagonalRegressionResult(
    override val weights: DenseVector,
    override val bias: Double,
    /** Posterior precision (inverse variance) on the bias term. */
    val biasPrecision: Double,
    override val totalWeights: Double,
    override val step: Long,
    /** Per-coefficient precision (inverse variance). Same length as [weights]. */
    val precision: DenseVector,
    override val link: Link = Link.Identity,
    override val sse: Double = 0.0,
) : LinearRegressionResult

/**
 * Full multivariate-Gaussian posterior in square-root information form: the joint uncertainty is
 * carried as the Cholesky factor of the posterior precision `H`, and the covariance is `H⁻¹`.
 *
 * Every consumer reaches the covariance through a triangular solve rather than an inverse. A
 * Thompson draw `w ~ N(mean, S)` is `mean + L⁻ᵀ u` for `u ~ N(0, I)`, because `L⁻ᵀ (L⁻ᵀ)ᵀ = H⁻¹`;
 * a predictive standard deviation `sqrt(xᵀ S x)` is the 2-norm of `L⁻¹ x`. Both are O(n²), the same
 * cost the covariance form paid, and neither needs the n×n inverse materialised.
 */
data class PrecisionRegressionResult(
    override val weights: DenseVector,
    override val bias: Double,
    /** Posterior precision (inverse variance) on the bias term. */
    val biasPrecision: Double,
    override val totalWeights: Double,
    override val step: Long,
    /** Cholesky factor of the posterior precision over [weights]: `H = L·Lᵀ`, covariance `S = H⁻¹`.
     *  Only the lower triangle is meaningful, matching koblas's factor convention. */
    val precisionL: DenseMatrix,
    override val link: Link = Link.Identity,
    override val sse: Double = 0.0,
) : LinearRegressionResult {
    init {
        // Check cols too, not just rows: every consumer indexes both dimensions, so a non-square
        // matrix would fail far from here, at the read site.
        require(precisionL.rows == weights.size && precisionL.cols == weights.size) {
            "precisionL must be ${weights.size}x${weights.size}; got ${precisionL.rows}x${precisionL.cols}"
        }
    }

    /**
     * Posterior covariance `S = (L·Lᵀ)⁻¹` materialised from [precisionL]. O(n³) and a fresh n×n
     * matrix per call, so it belongs in reporting and prior fitting; scoring paths should stay on
     * the factor.
     */
    fun covariance(): DenseMatrix = precisionL.choleskyInverse()

    /**
     * Posterior covariance into [out], which is returned. Every entry is written, so a buffer
     * carried across calls needs no clearing; still O(n³) each time, so this saves the allocation
     * rather than the work. [out] must not be [precisionL] itself.
     */
    fun covarianceInto(out: DenseMatrix): DenseMatrix = precisionL.choleskyInvertInto(out)
}

@Serializable
@SerialName("StochasticRegressionState")
internal data class StochasticRegressionState(
    val weights: DoubleArray,
    val bias: Double,
    val totalWeights: Double,
    val step: Long,
    val link: Link = Link.Identity,
    val sse: Double = 0.0,
    val updaterState: List<DoubleArray> = emptyList(),
) : StatState {
    override fun equals(other: Any?): Boolean = other is StochasticRegressionState &&
        weights.contentEquals(other.weights) &&
        bias == other.bias &&
        totalWeights == other.totalWeights &&
        step == other.step &&
        link == other.link &&
        sse == other.sse &&
        updaterState.size == other.updaterState.size &&
        updaterState.indices.all { updaterState[it].contentEquals(other.updaterState[it]) }

    override fun hashCode(): Int {
        var result = weights.contentHashCode()
        result = 31 * result + bias.hashCode()
        result = 31 * result + totalWeights.hashCode()
        result = 31 * result + step.hashCode()
        result = 31 * result + link.hashCode()
        result = 31 * result + sse.hashCode()
        for (moment in updaterState) result = 31 * result + moment.contentHashCode()
        return result
    }
}

@Serializable
@SerialName("DiagonalRegressionState")
internal data class DiagonalRegressionState(
    val weights: DoubleArray,
    val bias: Double,
    val biasPrecision: Double,
    val totalWeights: Double,
    val step: Long,
    val precision: DoubleArray,
    val link: Link = Link.Identity,
    val sse: Double = 0.0,
) : StatState {
    override fun equals(other: Any?): Boolean = other is DiagonalRegressionState &&
        weights.contentEquals(other.weights) &&
        bias == other.bias &&
        biasPrecision == other.biasPrecision &&
        totalWeights == other.totalWeights &&
        step == other.step &&
        precision.contentEquals(other.precision) &&
        link == other.link &&
        sse == other.sse

    override fun hashCode(): Int {
        var result = weights.contentHashCode()
        result = 31 * result + bias.hashCode()
        result = 31 * result + biasPrecision.hashCode()
        result = 31 * result + totalWeights.hashCode()
        result = 31 * result + step.hashCode()
        result = 31 * result + precision.contentHashCode()
        result = 31 * result + link.hashCode()
        result = 31 * result + sse.hashCode()
        return result
    }
}

@Serializable
@SerialName("PrecisionRegressionState")
internal data class PrecisionRegressionState(
    val weights: DoubleArray,
    val bias: Double,
    val biasPrecision: Double,
    val totalWeights: Double,
    val step: Long,
    val precisionL: DoubleArray,
    val link: Link = Link.Identity,
    val sse: Double = 0.0,
) : StatState {
    override fun equals(other: Any?): Boolean = other is PrecisionRegressionState &&
        weights.contentEquals(other.weights) &&
        bias == other.bias &&
        biasPrecision == other.biasPrecision &&
        totalWeights == other.totalWeights &&
        step == other.step &&
        precisionL.contentEquals(other.precisionL) &&
        link == other.link &&
        sse == other.sse

    override fun hashCode(): Int {
        var result = weights.contentHashCode()
        result = 31 * result + bias.hashCode()
        result = 31 * result + biasPrecision.hashCode()
        result = 31 * result + totalWeights.hashCode()
        result = 31 * result + step.hashCode()
        result = 31 * result + precisionL.contentHashCode()
        result = 31 * result + link.hashCode()
        result = 31 * result + sse.hashCode()
        return result
    }
}
