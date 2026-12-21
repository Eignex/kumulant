package com.eignex.kumulant.core

import com.eignex.kumulant.stat.quantile.DDSketchStat
import com.eignex.kumulant.stat.quantile.TDigestStat
import com.eignex.kumulant.stat.summary.CountStat
import com.eignex.kumulant.stat.summary.MeanStat
import com.eignex.kumulant.stat.summary.SumStat
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class EmptyReadSemanticsTest {

    @Test
    fun `empty sums and counts are zero`() {
        assertEquals(0.0, SumStat().read().sum)
        assertEquals(0.0, CountStat().read().sum, "an empty count is genuinely zero")
    }

    @Test
    fun `isEmpty is the same check whatever the count is called`() {
        val empties: List<HasObservationCount> = listOf(
            MeanStat().read(),
            DDSketchStat().read(),
            TDigestStat().read(),
        )
        for (r in empties) assertTrue(r.isEmpty, "${r::class.simpleName} should report isEmpty")

        val populated: List<HasObservationCount> = listOf(
            MeanStat().apply { update(1.0) }.read(),
            DDSketchStat().apply { update(1.0) }.read(),
            TDigestStat().apply { update(1.0) }.read(),
        )
        for (r in populated) assertTrue(!r.isEmpty, "${r::class.simpleName} should not report isEmpty")
    }

    @Test
    fun `a populated quantile estimator reports finite quantiles again`() {
        val sketch = DDSketchStat(probabilities = doubleArrayOf(0.5))
        sketch.update(42.0)
        assertTrue(sketch.read().quantiles[0].isFinite(), "the sentinel must not persist past the first observation")
        sketch.reset()
        assertTrue(sketch.read().quantiles[0].isNaN(), "reset returns the sketch to empty")
    }
}
