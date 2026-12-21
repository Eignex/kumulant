package com.eignex.kumulant.stat.quantile

import com.eignex.kumulant.core.Concurrency
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ReservoirHistogramTest {

    @Test
    fun `restored admission continues the seeded stream after rejected draws`() {
        val original = ReservoirHistogramStat(capacity = 5, seed = 42)
        repeat(100) { original.update(it.toDouble()) }
        val restored = ReservoirHistogramStat(capacity = 5, seed = 42)
        restored.restoreState(original.exportState())

        for (i in 100 until 200) {
            original.update(i.toDouble())
            restored.update(i.toDouble())
        }

        assertEquals(original.read(), restored.read())
    }

    @Test
    fun `uniform weight scaling preserves reservoir selection at both priority extremes`() {
        val unit = ReservoirHistogramStat(capacity = 5, seed = 42)
        repeat(1000) { unit.update(it.toDouble()) }
        for (weight in listOf(Double.MIN_VALUE, 1e-9, 1e13, 1e18, Double.MAX_VALUE)) {
            val scaled = ReservoirHistogramStat(capacity = 5, seed = 42)

            repeat(1000) { scaled.update(it.toDouble(), weight = weight) }

            assertContentEquals(unit.read().values, scaled.read().values, "weight=$weight")
        }
    }

    @Test
    fun `extreme priorities remain ordered across merges with ordinary keys`() {
        val stat = ReservoirHistogramStat(capacity = 2, seed = 1)
        val shard = ReservoirHistogramStat(capacity = 2, seed = 2)
        shard.update(1.0, weight = 1e-9)
        shard.update(3.0, weight = 1e18)
        stat.update(2.0)

        stat.merge(shard.read())

        assertEquals(setOf(2.0, 3.0), stat.read().values.toSet())
    }

    @Test
    fun `raw and logarithmic priorities compete on the same scale`() {
        val stat = ReservoirHistogramStat(capacity = 1, seed = 42)
        val raw = ReservoirResult(doubleArrayOf(1.0), doubleArrayOf(1.0 - 1e-14), 1, 1L, 1.0)
        stat.restoreState(raw)

        stat.update(2.0, weight = 1e10)

        assertEquals(1.0, stat.read().values.single())
    }

    @Test
    fun `weighted admission matches sequential scan across modes`() {
        val reference = ReservoirHistogramStat(capacity = 17, seed = 42, concurrency = Concurrency.Relaxed)
        val stats = Concurrency.entries.map { ReservoirHistogramStat(capacity = 17, seed = 42, concurrency = it) }
        for (i in 1..500) {
            val weight = (i % 7 + 1).toDouble()
            reference.update(i.toDouble(), weight = weight)
            for (stat in stats) stat.update(i.toDouble(), weight = weight)
        }

        for (stat in stats) assertEquals(reference.read(), stat.read(), "mode=${stat.concurrency}")
    }

    @Test
    fun `equal minimum priorities evict the lowest slot`() {
        for (mode in Concurrency.entries) {
            val stat = ReservoirHistogramStat(capacity = 4, concurrency = mode)
            stat.merge(
                ReservoirResult(
                    doubleArrayOf(10.0, 20.0, 30.0, 40.0),
                    doubleArrayOf(0.9, 0.1, 0.1, 0.2),
                    4,
                    4L,
                    4.0,
                ),
            )

            stat.merge(ReservoirResult(doubleArrayOf(50.0, 60.0, 70.0), doubleArrayOf(0.3, 0.1, 0.4), 4, 3L, 3.0))

            assertTrue(stat.read().values.contentEquals(doubleArrayOf(10.0, 50.0, 70.0, 40.0)), "mode=$mode")
        }
    }

    @Test
    fun `nonfinite merged priorities preserve sequential scan selection`() {
        for (keys in listOf(
            doubleArrayOf(0.0, -0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 0.5, 0.75),
            doubleArrayOf(Double.NaN, 0.3, 0.2, 0.9, 0.8, 0.7),
            doubleArrayOf(0.1, Double.NaN, 0.2, 0.9, 0.8, 0.7),
        )) {
            val reference = ReservoirHistogramStat(capacity = 3, concurrency = Concurrency.Relaxed)
            val snapshot = ReservoirResult(DoubleArray(keys.size) { it.toDouble() }, keys, 3, keys.size.toLong(), 6.0)
            reference.merge(snapshot)
            for (mode in Concurrency.entries) {
                val stat = ReservoirHistogramStat(capacity = 3, concurrency = mode)

                stat.merge(snapshot)

                assertEquals(reference.read(), stat.read(), "mode=$mode keys=${keys.toList()}")
            }
        }
    }

    @Test
    fun `reset clears retained priorities before subsequent merges`() {
        for (mode in Concurrency.entries) {
            val stat = ReservoirHistogramStat(capacity = 2, concurrency = mode)
            stat.merge(ReservoirResult(doubleArrayOf(1.0, 2.0), doubleArrayOf(Double.NaN, 1.0), 2, 2L, 2.0))
            stat.reset()
            val snapshot = ReservoirResult(doubleArrayOf(3.0, 4.0, 5.0), doubleArrayOf(0.3, 0.2, 0.4), 2, 3L, 3.0)
            val fresh = ReservoirHistogramStat(capacity = 2, concurrency = mode)
            fresh.merge(snapshot)

            stat.merge(snapshot)

            assertEquals(fresh.read(), stat.read(), "mode=$mode")
        }
    }

    @Test
    fun `create produces independent stat`() {
        val a = ReservoirHistogramStat(capacity = 10, seed = 5)
        for (i in 1..100) a.update(i.toDouble())
        val b = a.create()
        assertEquals(0, b.read().values.size)
        assertTrue(a.read().values.isNotEmpty())
    }

    @Test
    fun `empty reservoir`() {
        val r = ReservoirHistogramStat(capacity = 100).read()
        assertEquals(0, r.values.size)
        assertEquals(0L, r.totalSeen)
    }

    @Test
    fun `fills up to capacity then stays at capacity`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 42)
        for (i in 1..5) res.update(i.toDouble())
        assertEquals(5, res.read().values.size)
        for (i in 6..1000) res.update(i.toDouble())
        val r = res.read()
        assertEquals(10, r.values.size)
        assertEquals(1000L, r.totalSeen)
    }

    @Test
    fun `uniform stream sample median near population median`() {
        val res = ReservoirHistogramStat(capacity = 500, seed = 7)
        for (i in 1..10000) res.update(i.toDouble())
        val q = res.read().quantile(0.5)
        assertTrue(q in 4000.0..6000.0, "median=$q")
    }

    @Test
    fun `weighted sampling biases toward heavy weight`() {
        val res = ReservoirHistogramStat(capacity = 50, seed = 11)
        repeat(1000) { res.update(0.0, weight = 1.0) }
        repeat(1000) { res.update(100.0, weight = 50.0) }
        val mean = res.read().values.average()
        assertTrue(mean > 50.0, "expected heavy bias toward 100, got mean=$mean")
    }

    @Test
    fun `an inert or negative weight is ignored`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        res.update(1.0, weight = 0.0)
        res.update(1.0, weight = -1.0)
        res.update(1.0, weight = Double.NaN)
        assertEquals(0, res.read().values.size)
        assertEquals(0L, res.read().totalSeen)
    }

    @Test
    fun `a NaN value is sampled like any other rather than ignored`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)

        res.update(Double.NaN)

        assertEquals(1, res.read().values.size, "a NaN value must not be silently discarded")
        assertEquals(1L, res.read().totalSeen)
    }

    @Test
    fun `copies draw independent admission streams`() {
        val template = ReservoirHistogramStat(capacity = 8, seed = 99)
        val first = template.create()
        val second = template.create()
        for (i in 1..200) {
            first.update(i.toDouble())
            second.update(i.toDouble())
        }
        assertFalse(first.read().values.contentEquals(second.read().values))
    }

    @Test
    fun `deterministic with fixed seed`() {
        val a = ReservoirHistogramStat(capacity = 20, seed = 1234)
        val b = ReservoirHistogramStat(capacity = 20, seed = 1234)
        for (i in 1..500) {
            a.update(i.toDouble())
            b.update(i.toDouble())
        }
        assertTrue(a.read().values.contentEquals(b.read().values))
    }

    @Test
    fun `merge combines two reservoirs`() {
        val a = ReservoirHistogramStat(capacity = 50, seed = 1)
        val b = ReservoirHistogramStat(capacity = 50, seed = 2)
        for (i in 1..200) a.update(i.toDouble())
        for (i in 201..400) b.update(i.toDouble())
        a.merge(b.read())
        val r = a.read()
        assertEquals(50, r.values.size)
        assertEquals(400L, r.totalSeen)
        assertTrue(r.values.any { it > 200.0 }, "merged sample should include upper half")
    }

    @Test
    fun `invalid capacity throws`() {
        assertFailsWith<IllegalArgumentException> { ReservoirHistogramStat(capacity = 0) }
        assertFailsWith<IllegalArgumentException> { ReservoirHistogramStat(capacity = -1) }
    }

    @Test
    fun `toSparseHistogram on empty reservoir returns empty arrays`() {
        val r = ReservoirHistogramStat(capacity = 10).read()
        val h = r.toSparseHistogram(binCount = 5)
        assertEquals(0, h.lowerBounds.size)
        assertEquals(0, h.upperBounds.size)
        assertEquals(0, h.weights.size)
    }

    @Test
    fun `toSparseHistogram with a single distinct value collapses to one bin`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        repeat(5) { res.update(7.0) }
        val h = res.read().toSparseHistogram(binCount = 4)
        assertEquals(1, h.lowerBounds.size)
        assertEquals(7.0, h.lowerBounds[0])
        assertTrue(h.upperBounds[0] > h.lowerBounds[0])
        assertEquals(5.0, h.weights[0])
    }

    @Test
    fun `toSparseHistogram buckets distinct values into populated bins only`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        listOf(0.0, 1.0, 2.0, 3.0).forEach { res.update(it) }
        val h = res.read().toSparseHistogram(binCount = 4)
        assertEquals(4, h.weights.size)
        assertEquals(4.0, h.weights.sum())
    }

    @Test
    fun `toSparseHistogram contains the largest sample in its last bucket`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        listOf(0.0, 1.0, 2.0, 3.0).forEach { res.update(it) }

        val h = res.read().toSparseHistogram(binCount = 4)

        assertTrue(3.0 >= h.lowerBounds.last() && 3.0 < h.upperBounds.last())
    }

    @Test
    fun `toSparseHistogram rejects non-positive bin count`() {
        val r = ReservoirHistogramStat(capacity = 10).read()
        assertFailsWith<IllegalArgumentException> { r.toSparseHistogram(binCount = 0) }
    }

    @Test
    fun `quantile rejects out-of-range probability`() {
        val r = ReservoirHistogramStat(capacity = 10).read()
        assertFailsWith<IllegalArgumentException> { r.quantile(-0.1) }
        assertFailsWith<IllegalArgumentException> { r.quantile(1.1) }
    }

    @Test
    fun `quantile on empty reservoir returns NaN`() {
        val r = ReservoirHistogramStat(capacity = 10).read()
        assertTrue(r.quantile(0.5).isNaN())
    }

    @Test
    fun `quantile on a single-value reservoir returns that value`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        res.update(42.0)
        assertEquals(42.0, res.read().quantile(0.5))
    }

    @Test
    fun `quantile endpoints preserve infinite samples`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        listOf(Double.NEGATIVE_INFINITY, 0.0, Double.POSITIVE_INFINITY).forEach { res.update(it) }
        val result = res.read()

        for ((probability, expected) in listOf(0.0 to Double.NEGATIVE_INFINITY, 1.0 to Double.POSITIVE_INFINITY)) {
            assertEquals(expected, result.quantile(probability))
        }
    }

    @Test
    fun `quantile between equal infinite samples preserves their value`() {
        for (value in listOf(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY)) {
            val res = ReservoirHistogramStat(capacity = 10, seed = 1)
            repeat(2) { res.update(value) }

            assertEquals(value, res.read().quantile(0.5))
        }
    }

    @Test
    fun `quantile interpolation does not overflow across finite extremes`() {
        val res = ReservoirHistogramStat(capacity = 10, seed = 1)
        res.update(-Double.MAX_VALUE)
        res.update(Double.MAX_VALUE)

        assertEquals(0.0, res.read().quantile(0.5))
    }
}
