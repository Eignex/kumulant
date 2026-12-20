package com.eignex.kumulant.stat.quantile

import kotlin.math.abs
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class TDigestTest {

    @Test
    fun `a tiny centroid weight still shifts the compressed mean`() {
        for (value in listOf(-1e100, 1e100)) {
            for (merge in listOf(false, true)) {
                val stat = TDigestStat(compression = 1.0)
                stat.update(0.0, weight = 1e200)
                val source = if (merge) stat.create() else stat
                source.update(value, weight = 1e-200)
                if (merge) stat.merge(source.read())

                val expected = if (value < 0.0) -1e-300 else 1e-300
                assertEquals(expected, stat.read().means.single(), 1e-314, "value=$value merge=$merge")
            }
        }
    }

    @Test
    fun `a shared histogram boundary preserves equal subnormal values`() {
        val stat = TDigestStat()
        repeat(2) { stat.update(Double.MIN_VALUE) }

        assertEquals(Double.MIN_VALUE, stat.read().toSparseHistogram().upperBounds.first())
    }

    @Test
    fun `a merged digest retains the weight of NaN observations`() {
        val source = TDigestStat()
        source.update(Double.NaN, weight = 2.0)
        val target = source.create()
        target.merge(source.read())

        assertEquals(2.0, target.read().totalWeight)
    }

    @Test
    fun `streams with NaNs have bounded centroid counts`() {
        for (alternate in listOf(Double.NaN, 1.0)) {
            val stat = TDigestStat(compression = 10.0)
            repeat(500) { stat.update(if (it % 2 == 0) Double.NaN else alternate) }

            assertTrue(stat.read().means.size <= 60, "alternate=$alternate")
        }
    }

    @Test
    fun `histogram boundaries between large finite centroids stay finite`() {
        val stat = TDigestStat()
        stat.update(1e308)
        stat.update(1.2e308)

        assertEquals(1.1e308, stat.read().toSparseHistogram().upperBounds.first(), 1e293)
    }

    @Test
    fun `unequal centroid array lengths are rejected before merge changes the digest`() {
        val stat = TDigestStat()
        stat.update(3.0)
        val before = stat.read()
        val invalid = before.copy(means = doubleArrayOf(1.0, 2.0))

        assertFailsWith<IllegalArgumentException> { stat.merge(invalid) }
        assertEquals(before, stat.read())
    }

    @Test
    fun `the midpoint of opposite finite extremes is zero`() {
        for (compression in listOf(1.0, 100.0)) {
            val stat = TDigestStat(compression, probabilities = doubleArrayOf(0.5))
            stat.update(-Double.MAX_VALUE)
            stat.update(Double.MAX_VALUE)

            assertEquals(0.0, stat.read().quantiles.single(), "compression=$compression")
        }
    }

    @Test
    fun `signed zero centroids retain observation order across buffer sizes`() {
        for (size in listOf(1, 2, 3, 4, 5, 9, 17)) {
            val values = DoubleArray(size) { if (it % 2 == 0) 0.0 else -0.0 }
            val td = TDigestStat(compression = 100.0)
            for (value in values) td.update(value)

            val means = td.read().means

            assertContentEquals(values.map { it.toRawBits() }, means.map { it.toRawBits() }, "size=$size")
        }
    }

    @Test
    fun `NaN centroids retain IEEE merge ordering`() {
        val td = TDigestStat(compression = 100.0)
        for (value in doubleArrayOf(2.0, Double.NaN, -1.0, Double.NaN, 1.0)) td.update(value)

        val means = td.read().means

        assertContentEquals(doubleArrayOf(1.0, Double.NaN, -1.0, Double.NaN, 2.0), means)
    }

    @Test
    fun `empty digest returns NaN quantiles`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.5, 0.9))
        val r = td.read()
        assertTrue(r.quantiles[0].isNaN(), "p50 was ${r.quantiles[0]}")
        assertTrue(r.quantiles[1].isNaN(), "p90 was ${r.quantiles[1]}")
        assertEquals(0.0, r.totalWeight)
        assertTrue(r.isEmpty)
    }

    @Test
    fun `single value returns that value`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.1, 0.5, 0.9))
        td.update(42.0)
        val r = td.read()
        for (q in r.quantiles) assertEquals(42.0, q, 1e-9)
    }

    @Test
    fun `p50 of 1 to 100 is near 50`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.5))
        for (i in 1..100) td.update(i.toDouble())
        val q = td.read().quantiles[0]
        assertTrue(q in 47.0..53.0, "p50=$q")
    }

    @Test
    fun `p90 of 1 to 1000 is near 900`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.9))
        for (i in 1..1000) td.update(i.toDouble())
        val q = td.read().quantiles[0]
        assertTrue(q in 880.0..920.0, "p90=$q")
    }

    @Test
    fun `extreme quantiles are accurate`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.99, 0.999))
        for (i in 1..10000) td.update(i.toDouble())
        val r = td.read()
        assertTrue(abs(r.quantiles[0] - 9900.0) < 100.0, "p99=${r.quantiles[0]}")
        assertTrue(abs(r.quantiles[1] - 9990.0) < 50.0, "p999=${r.quantiles[1]}")
    }

    @Test
    fun `quantiles are monotonic`() {
        val td = TDigestStat(
            probabilities = doubleArrayOf(0.1, 0.25, 0.5, 0.75, 0.9, 0.99),
        )
        for (i in 1..1000) td.update(i.toDouble())
        val qs = td.read().quantiles
        for (i in 0 until qs.size - 1) {
            assertTrue(qs[i] <= qs[i + 1], "non-monotonic: ${qs.toList()}")
        }
    }

    @Test
    fun `handles negative values`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.5))
        for (i in -50..-1) td.update(i.toDouble())
        for (i in 1..50) td.update(i.toDouble())
        val q = td.read().quantiles[0]
        assertTrue(q in -5.0..5.0, "p50=$q")
    }

    @Test
    fun `weighted updates shift quantile`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.5))
        for (i in 1..50) td.update(i.toDouble(), weight = 1.0)
        for (i in 51..100) td.update(i.toDouble(), weight = 5.0)
        val q = td.read().quantiles[0]
        assertTrue(q > 60.0, "weighted p50 should shift up, got $q")
    }

    @Test
    fun `a NaN value is absorbed rather than ignored`() {
        val td = TDigestStat(probabilities = doubleArrayOf(0.5))

        td.update(Double.NaN)

        assertEquals(1.0, td.read().totalWeight, "a NaN value must not be silently discarded")
    }

    @Test
    fun `centroid count bounded by compression`() {
        val compression = 100.0
        val td = TDigestStat(compression = compression, probabilities = doubleArrayOf(0.5))
        for (i in 1..50000) td.update(i.toDouble())
        val n = td.read().means.size
        assertTrue(n <= 6 * compression, "centroid count $n exceeded ~6xdelta bound")
    }

    @Test
    fun `merge combines two digests`() {
        val a = TDigestStat(probabilities = doubleArrayOf(0.5))
        val b = TDigestStat(probabilities = doubleArrayOf(0.5))
        for (i in 1..50) a.update(i.toDouble())
        for (i in 51..100) b.update(i.toDouble())
        a.merge(b.read())
        val r = a.read()
        assertEquals(100.0, r.totalWeight, 1e-9)
        assertTrue(r.quantiles[0] in 47.0..53.0, "merged p50=${r.quantiles[0]}")
    }

    @Test
    fun `merge rejects mismatched compression`() {
        val a = TDigestStat(compression = 100.0)
        val bResult = TDigestStat(compression = 50.0).read()
        assertFailsWith<IllegalArgumentException> { a.merge(bResult) }
    }

    @Test
    fun `invalid compression throws`() {
        assertFailsWith<IllegalArgumentException> { TDigestStat(compression = 0.0) }
        assertFailsWith<IllegalArgumentException> { TDigestStat(compression = -1.0) }
    }

    @Test
    fun `toSparseHistogram on empty digest returns empty arrays`() {
        val r = TDigestStat().read()
        val h = r.toSparseHistogram()
        assertEquals(0, h.lowerBounds.size)
        assertEquals(0, h.upperBounds.size)
        assertEquals(0, h.weights.size)
    }

    @Test
    fun `toSparseHistogram on a single-centroid digest collapses to one bin`() {
        val td = TDigestStat()
        td.update(5.0)
        val r = td.read()
        assertEquals(1, r.means.size)
        val h = r.toSparseHistogram()
        assertEquals(1, h.lowerBounds.size)
        assertEquals(5.0, h.lowerBounds[0])
        assertEquals(5.0, h.upperBounds[0])
        assertEquals(1.0, h.weights[0])
    }

    @Test
    fun `toSparseHistogram spans the centroid range`() {
        val td = TDigestStat(compression = 50.0)
        for (i in 1..200) td.update(i.toDouble())
        val r = td.read()
        val h = r.toSparseHistogram()
        assertEquals(r.means.size, h.lowerBounds.size)
        assertEquals(r.means.first(), h.lowerBounds.first())
        assertEquals(r.means.last(), h.upperBounds.last())
        for (i in 0 until r.means.size - 1) {
            assertEquals(h.upperBounds[i], h.lowerBounds[i + 1])
        }
    }

    @Test
    fun `infinite observations stay infinite centroids`() {
        val t = TDigestStat(probabilities = doubleArrayOf(0.5, 1.0))
        repeat(20_000) { t.update(it.toDouble()) }
        repeat(500) { t.update(Double.POSITIVE_INFINITY) }
        repeat(500) { t.update(Double.NEGATIVE_INFINITY) }
        val r = t.read()
        assertTrue(r.means.none { it.isNaN() }, "means=${r.means.toList().takeLast(4)}")
        assertEquals(Double.POSITIVE_INFINITY, r.quantiles[1])
    }
}
