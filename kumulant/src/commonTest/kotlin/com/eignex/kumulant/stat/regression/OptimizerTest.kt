package com.eignex.kumulant.stat.regression

import com.eignex.kumulant.fitLine
import com.eignex.kumulant.schema.expr.Const
import com.eignex.kumulant.schema.optimizer.Adam
import com.eignex.kumulant.stat.regression.glm.ConstantRate
import com.eignex.kumulant.stat.regression.glm.Penalty
import com.eignex.kumulant.stat.regression.glm.StochasticRegressionStat
import kotlin.math.abs
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class OptimizerTest {

    @Test
    fun `Adam converges on a small regression`() {
        val stat = StochasticRegressionStat(
            featureSize = 3,
            optimizer = Adam(learningRate = ConstantRate(0.05)),
        )
        val truth = doubleArrayOf(1.5, -2.0, 0.5)
        fitLine(stat, truth, intercept = 0.3)
        val r = stat.read()
        for (i in truth.indices) {
            assertTrue(abs(r.weights[i] - truth[i]) < 0.15, "weight[$i]=${r.weights[i]} truth=${truth[i]}")
        }
        assertTrue(abs(r.bias - 0.3) < 0.15, "bias=${r.bias}")
    }

    @Test
    fun `Adam rejects a beta of one rather than learning nothing`() {
        assertFailsWith<IllegalArgumentException> { AdamOptimizer(2, Const(0.1), beta1 = 1.0) }
        assertFailsWith<IllegalArgumentException> { AdamOptimizer(2, Const(0.1), beta2 = 1.0) }
    }

    @Test
    fun `Adam still accepts a beta of zero`() {
        AdamOptimizer(2, Const(0.1), beta1 = 0.0, beta2 = 0.0)
    }

    @Test
    fun `Sgd rejects a non-positive feature size like its siblings`() {
        assertFailsWith<IllegalArgumentException> { SgdOptimizer(0, Const(0.1)) }
        assertFailsWith<IllegalArgumentException> { SgdOptimizer(-1, Const(0.1)) }
    }

    @Test
    fun `Penalty requires Sgd optimizer`() {
        assertFailsWith<IllegalArgumentException> {
            StochasticRegressionStat(
                featureSize = 2,
                optimizer = Adam(),
                penalty = Penalty.L2(0.1),
            )
        }
    }
}
