package com.eignex.kumulant.operation

import com.eignex.kumulant.DELTA
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.schema.spec.ResampleAggregator
import com.eignex.kumulant.stat.summary.SumStat
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration.Companion.microseconds
import kotlin.time.Duration.Companion.milliseconds

class ResampleTest {

    @Test
    fun `a closed bucket forwards the selected aggregate`() {
        val cases = listOf(
            ResampleAggregator.Mean to 3.75,
            ResampleAggregator.Sum to 15.0,
            ResampleAggregator.Last to 3.0,
            ResampleAggregator.Min to 1.0,
            ResampleAggregator.Max to 7.0,
        )
        for ((aggregator, expected) in cases) {
            val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = aggregator)
            stat.update(4.0, 10_000_000L)
            stat.update(1.0, 30_000_000L)
            stat.update(7.0, 50_000_000L)
            stat.update(3.0, 80_000_000L)

            stat.update(9.0, 150_000_000L)

            assertEquals(expected, stat.read().sum, DELTA, "aggregator=$aggregator")
        }
    }

    @Test
    fun `in-progress bucket is held until a later bucket arrives`() {
        val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Mean)
        stat.update(value = 2.0, timestampNanos = 0L)
        stat.update(value = 4.0, timestampNanos = 50_000_000L)
        assertEquals(0.0, stat.read().sum, DELTA)
    }

    @Test
    fun `multiple closed buckets each forward one observation`() {
        val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Mean)
        stat.update(value = 1.0, timestampNanos = 0L)
        stat.update(value = 3.0, timestampNanos = 50_000_000L)
        stat.update(value = 4.0, timestampNanos = 110_000_000L)
        stat.update(value = 6.0, timestampNanos = 150_000_000L)
        stat.update(value = 7.0, timestampNanos = 250_000_000L)
        assertEquals(2.0 + 5.0, stat.read().sum, DELTA)
    }

    @Test
    fun `a downdate opening a bucket is rejected`() {
        val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Mean)
        assertFailsWith<IllegalArgumentException> {
            stat.update(value = 10.0, timestampNanos = 10_000_000L, weight = -1.0)
        }
    }

    @Test
    fun `a downdate emptying the bucket is rejected without changing it`() {
        val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Mean)
        stat.update(value = 10.0, timestampNanos = 10_000_000L, weight = 1.0)
        assertFailsWith<IllegalArgumentException> {
            stat.update(value = 20.0, timestampNanos = 50_000_000L, weight = -1.0)
        }
        stat.update(value = 7.0, timestampNanos = 150_000_000L, weight = 1.0)
        assertEquals(10.0, stat.read().sum, DELTA)
    }

    @Test
    fun `a partial downdate is honoured as a weighted removal`() {
        val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Mean)
        stat.update(value = 10.0, timestampNanos = 10_000_000L, weight = 2.0)
        stat.update(value = 20.0, timestampNanos = 50_000_000L, weight = -1.0)
        stat.update(value = 7.0, timestampNanos = 150_000_000L, weight = 1.0)
        assertEquals(0.0, stat.read().sum, DELTA)
    }

    @Test
    fun `negative bucket duration is rejected`() {
        assertFailsWith<IllegalArgumentException> {
            SumStat().resampleByTime(bucket = (-1L).milliseconds, aggregator = ResampleAggregator.Mean)
        }
    }

    @Test
    fun `reset clears the in-progress bucket and the delegate`() {
        val stat = SumStat().resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Sum)
        stat.update(value = 1.0, timestampNanos = 0L)
        stat.update(value = 7.0, timestampNanos = 200_000_000L)
        stat.reset()
        stat.update(value = 5.0, timestampNanos = 0L)
        stat.update(value = 9.0, timestampNanos = 250_000_000L)
        assertEquals(5.0, stat.read().sum, DELTA)
    }

    @Test
    fun `a late arrival joins the open bucket instead of closing it twice`() {
        val stat = SumStat().resampleByTime(bucket = 1000.milliseconds, aggregator = ResampleAggregator.Last)
        stat.update(value = 1.0, timestampNanos = 0L)
        stat.update(value = 2.0, timestampNanos = 2_000_000_000L)
        stat.update(value = 3.0, timestampNanos = 1_000_000_000L)
        stat.update(value = 4.0, timestampNanos = 2_500_000_000L)
        stat.update(value = 5.0, timestampNanos = 3_000_000_000L)
        assertEquals(5.0, stat.read().sum, DELTA)
    }

    @Test
    fun `min and max aggregators forward the bucket extremes at every concurrency`() {
        for (concurrency in Concurrency.entries) {
            val min = SumStat(
                concurrency,
            ).resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Min)
            val max = SumStat(
                concurrency,
            ).resampleByTime(bucket = 100.milliseconds, aggregator = ResampleAggregator.Max)
            for (stat in listOf(min, max)) {
                stat.update(value = 5.0, timestampNanos = 10_000_000L)
                stat.update(value = 3.0, timestampNanos = 20_000_000L)
                stat.update(value = 7.0, timestampNanos = 150_000_000L)
            }
            assertEquals(3.0, min.read().sum, DELTA, "$concurrency")
            assertEquals(5.0, max.read().sum, DELTA, "$concurrency")
        }
    }
}

class ResampleDowndateGuardTest {

    @Test
    fun `a late downdate is charged against the bucket it lands in`() {
        val s = SumStat().resampleByTime(bucket = 1.microseconds, aggregator = ResampleAggregator.Mean)
        s.update(10.0, timestampNanos = 100L, weight = 1.0)
        s.update(20.0, timestampNanos = 1100L, weight = 3.0)
        s.update(20.0, timestampNanos = 500L, weight = -1.0)
        assertEquals(10.0, s.read(1200L).sum, DELTA)
    }
}
