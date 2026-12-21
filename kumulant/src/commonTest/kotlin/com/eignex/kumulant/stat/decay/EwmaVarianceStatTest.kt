package com.eignex.kumulant.stat.decay

import com.eignex.kumulant.DELTA
import com.eignex.kumulant.stat.summary.WeightedVarianceResult
import kotlin.math.exp
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class EwmaVarianceStatTest {

    @Test
    fun `a single observation contributes no variance even when its mean rounds up`() {
        val stat = EwmaVarianceStat(alpha = 0.2)

        stat.update(7.0)

        assertEquals(0.0, stat.read().variance)
    }

    @Test
    fun `variance of close observations at a large offset matches their decayed weights`() {
        val stat = EwmaVarianceStat(alpha = 0.2)
        val decay = exp(-stat.alpha)

        stat.update(3e9)
        stat.update(3e9 + 2.0)

        assertEquals(4.0 * decay / ((1.0 + decay) * (1.0 + decay)), stat.read().variance, 1e-6)
    }

    @Test
    fun `EwmaVarianceStat tracking volatility shift`() {
        val stat = EwmaVarianceStat(alpha = 0.1)

        repeat(50) { stat.update(10.0, 1.0) }
        val lowVar = stat.read().variance

        stat.update(1000.0, 1.0)
        val highVar = stat.read().variance

        assertTrue(highVar > lowVar, "VarianceStat should spike on outlier")
    }

    @Test
    fun `EwmaVarianceStat empty merge`() {
        val stat = EwmaVarianceStat(alpha = 0.1)
        stat.update(10.0, 1.0)
        stat.update(20.0, 1.0)
        val currentVar = stat.read().variance

        stat.merge(WeightedVarianceResult(0.0, 0.0, 0.0))

        assertEquals(currentVar, stat.read().variance, DELTA)
    }

    @Test
    fun `EwmaVarianceStat bias correction prevents zero division`() {
        val stat = EwmaVarianceStat(alpha = 0.1)

        assertEquals(0.0, stat.read().mean, DELTA)
        assertEquals(0.0, stat.read().variance, DELTA)
    }

    @Test
    fun `EwmaVarianceStat before any update returns zero state`() {
        val v = EwmaVarianceStat(alpha = 0.1)
        val r = v.read()
        assertEquals(0.0, r.totalWeights, DELTA)
        assertEquals(0.0, r.mean, DELTA)
        assertEquals(0.0, r.variance, DELTA)
    }

    @Test
    fun `a constant stream has zero variance whatever its level`() {
        val stat = EwmaVarianceStat(alpha = 0.1)
        repeat(25) { stat.update(100.0) }
        assertEquals(0.0, stat.read(0L).variance, 1e-9)
    }

    @Test
    fun `variance is invariant to shifting the whole stream`() {
        fun varianceOf(offset: Double): Double {
            val stat = EwmaVarianceStat(alpha = 0.2)
            for (v in listOf(1.0, 3.0, 2.0, 5.0, 4.0)) stat.update(v + offset)
            return stat.read(0L).variance
        }
        assertEquals(varianceOf(0.0), varianceOf(1000.0), 1e-6)
    }
}
