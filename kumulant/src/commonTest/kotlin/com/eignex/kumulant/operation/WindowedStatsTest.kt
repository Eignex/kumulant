package com.eignex.kumulant.operation

import com.eignex.kumulant.DELTA
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.Stat
import com.eignex.kumulant.schema.expr.X
import com.eignex.kumulant.schema.runtime.materialize
import com.eignex.kumulant.schema.spec.CounterRate
import com.eignex.kumulant.schema.spec.Crossing
import com.eignex.kumulant.schema.spec.GroupStatSpec
import com.eignex.kumulant.schema.spec.ReservoirHistogram
import com.eignex.kumulant.schema.spec.Sum
import com.eignex.kumulant.stat.event.CrossingResult
import com.eignex.kumulant.stat.event.RunLengthStat
import com.eignex.kumulant.stat.rate.RateResult
import com.eignex.kumulant.stat.summary.MeanStat
import com.eignex.kumulant.stat.summary.SumResult
import com.eignex.kumulant.stat.summary.SumStat
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.Duration.Companion.seconds
import com.eignex.kumulant.schema.ops.diff as specDiff
import com.eignex.kumulant.schema.ops.transform as specTransform
import com.eignex.kumulant.schema.ops.windowed as specWindowed

private const val T0 = 0L
private const val T3 = 3_000_000_000L
private const val T9 = 9_000_000_000L
private const val T10 = 10_000_000_000L
private const val T11 = 11_000_000_000L
private const val T20 = 20_000_000_000L

class WindowedStatsTest {

    private fun sumWindowed(slices: Int = 10) = SumStat().windowed(duration = 10.seconds, slices = slices)

    @Test
    fun `grouped counters and crossings preserve transitions across slices`() {
        val spec = GroupStatSpec(mapOf("rate" to CounterRate(), "crossings" to Crossing(110.0)))
        val window = spec.specWindowed(10_000).materialize()
        val plain = spec.materialize()
        for (stat in listOf(window, plain)) {
            stat.update(100.0, T0)
            stat.update(120.0, T3)
        }

        assertEquals(plain.read(T9), window.read(T9))
    }

    @Test
    fun `counter increments use the weight of the first reading in each slice`() {
        val window = CounterRate().specWindowed(10_000).materialize()
        window.update(100.0, T0)
        window.update(110.0, T3, weight = 3.0)
        window.update(130.0, T9)

        assertEquals(50.0 / 9.0, window.read(T9).rate, DELTA)
    }

    @Test
    fun `counter windows exclude increments from expired predecessors`() {
        val window = CounterRate().specWindowed(10_000).materialize()
        window.update(100.0, T0)
        window.update(110.0, T3)
        window.update(130.0, T9)

        assertEquals(20.0 / 8.0, window.read(T11).rate, DELTA)
    }

    @Test
    fun `a counter reset discards earlier slices after restore`() {
        val window = CounterRate().specWindowed(10_000).materialize()
        window.update(80.0, T0)
        window.update(100.0, T0 + 1L)
        window.update(10.0, T3, weight = 2.0)
        val restored = window.create()
        restored.restoreState(window.exportState())
        restored.update(15.0, T9)

        assertEquals(25.0 / 6.0, restored.read(T9).rate, DELTA)
    }

    @Test
    fun `a reset within a slice replaces progress from prior slices`() {
        val window = CounterRate().specWindowed(10_000).materialize()
        window.update(100.0, T0)
        window.update(120.0, T3)
        window.update(10.0, T3 + 1L)
        val restored = window.create()
        restored.restoreState(window.exportState())

        assertEquals(10.0, restored.read(T9).totalValue)
    }

    @Test
    fun `counter windows ignore repeated progress below the high water mark`() {
        val window = CounterRate(treatDecreaseAsReset = false).specWindowed(10_000).materialize()
        window.update(100.0, T0)
        window.update(80.0, T3)
        window.update(90.0, T9)
        window.update(110.0, T9 + 1L, weight = 2.0)

        assertEquals(20.0, window.read(T9 + 1L).totalValue)
    }

    @Test
    fun `ignoring a counter decrease preserves independent deltas merged into the slice`() {
        val window = CounterRate(treatDecreaseAsReset = false).specWindowed(10_000).materialize()
        window.update(100.0, T0)
        window.update(80.0, T3)
        window.merge(RateResult(T3, 5.0, T9), T3)

        assertEquals(5.0, window.read(T9).totalValue)
    }

    @Test
    fun `crossings include transitions between slices and retain the final side`() {
        val window = Crossing(0.0).specWindowed(10_000).materialize()
        val plain = Crossing(0.0).materialize()
        for (stat in listOf(window, plain)) {
            stat.update(-1.0, T0)
            stat.update(1.0, T3)
            stat.update(-1.0, T3 + 1L)
            stat.update(1.0, T9)
        }

        assertEquals(plain.read(T9), window.read(T9))
    }

    @Test
    fun `merged crossings do not change the first side of a populated slice`() {
        val window = Crossing(0.0).specWindowed(10_000).materialize()
        window.update(-1.0, T0)
        window.update(-1.0, T3)
        window.merge(CrossingResult(0.0, 1, 0, true), T3)

        assertEquals(CrossingResult(0.0, 1, 0, false), window.read(T9))
    }

    @Test
    fun `restored crossing windows use a donated baseline only after the local predecessor expires`() {
        val window = Crossing(0.0).specWindowed(10_000).materialize()
        window.update(-1.0, T0)
        window.merge(CrossingResult(0.0, 1, 0, true), T3)
        window.update(-1.0, T3 + 1L)
        val restored = window.create()
        restored.restoreState(window.exportState())

        assertEquals(CrossingResult(0.0, 1, 0, false), restored.read(T9))
        assertEquals(CrossingResult(0.0, 1, 1, false), restored.read(T11))
    }

    @Test
    fun `polling a window leaves future reservoir admissions unchanged`() {
        val spec = ReservoirHistogram(capacity = 4, seed = 13L).specWindowed(10_000)
        val polled = spec.materialize()
        val control = spec.materialize()
        for (i in 0 until 10) {
            val time = i * 1_000_000_000L
            polled.read(time)
            polled.update(i.toDouble(), time)
            control.update(i.toDouble(), time)
        }

        assertEquals(control.read(T9), polled.read(T9))
    }

    @Test
    fun `restored reservoir windows continue draws in live and future slices`() {
        val spec = ReservoirHistogram(capacity = 4, seed = 13L).specWindowed(10_000)
        val original = spec.materialize()
        original.update(1.0, T0)
        val restored = spec.materialize()
        restored.restoreState(original.exportState())

        for (stat in listOf(original, restored)) {
            stat.update(2.0, T0)
            stat.update(3.0, T3)
        }

        assertEquals(original.read(T9), restored.read(T9))
    }

    @Test
    fun `the earliest replay slice survives a state round trip`() {
        val stat = sumWindowed()
        stat.update(5.0, Long.MIN_VALUE)
        val copy = stat.create()
        copy.restoreState(stat.exportState())

        assertEquals(5.0, copy.read(Long.MIN_VALUE + 1L).sum, DELTA)
    }

    @Test
    fun `a run ends at the newest slice after the ring wraps`() {
        val stat = RunLengthStat().windowed(10.seconds)
        stat.update(1.0, T9)
        stat.update(0.0, T10)

        assertEquals(0L, stat.read(T11).current)
    }

    @Test
    fun `nested windows use the read timestamp when merging slices`() {
        val stat = sumWindowed().windowed(10.seconds)
        stat.update(5.0, T3)

        assertEquals(5.0, stat.read(T9).sum, DELTA)
    }

    @Test
    fun `multiple updates in same slice accumulate`() {
        val w = sumWindowed()
        w.update(3.0, T3)
        w.update(4.0, T3)
        w.update(2.0, T3)
        assertEquals(9.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `updates in different slices all included when within window`() {
        val w = sumWindowed()
        w.update(1.0, T3)
        w.update(2.0, T9)
        assertEquals(3.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `all updates expire after full window elapses`() {
        val w = sumWindowed()
        w.update(99.0, T0)
        w.update(99.0, T3)
        w.update(99.0, T9)
        assertEquals(0.0, w.read(T20).sum, DELTA)
    }

    @Test
    fun `slot rotation evicts stale data from reused bucket`() {
        val w = sumWindowed()
        w.update(100.0, T0)
        w.update(7.0, T10)
        assertEquals(7.0, w.read(T11).sum, DELTA)
    }

    @Test
    fun `late out-of-order event is dropped`() {
        val w = sumWindowed()
        w.update(5.0, T10)
        w.update(99.0, T0)
        assertEquals(5.0, w.read(T11).sum, DELTA)
    }

    @Test
    fun `reset clears all buckets`() {
        val w = sumWindowed()
        w.update(10.0, T3)
        w.update(20.0, T9)
        w.reset()
        assertEquals(0.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `create produces fresh independent stat`() {
        val w1 = sumWindowed()
        w1.update(10.0, T3)
        val w2 = w1.create()
        w2.update(5.0, T3)
        assertEquals(10.0, w1.read(T9).sum, DELTA)
        assertEquals(5.0, w2.read(T9).sum, DELTA)
    }

    @Test
    fun `works with MeanStat stat`() {
        val w = MeanStat().windowed(duration = 10.seconds)
        w.update(4.0, T3)
        w.update(6.0, T9)
        assertEquals(5.0, w.read(T9).mean, DELTA)
    }

    @Test
    fun `single slice covers entire window`() {
        val w = SumStat().windowed(duration = 10.seconds, slices = 1)
        w.update(3.0, T0)
        w.update(4.0, T3)
        assertEquals(7.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `weighted update is respected`() {
        val w = sumWindowed()
        w.update(1.0, T3, weight = 5.0)
        assertEquals(5.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `read excludes slots newer than the read timestamp`() {
        val w = sumWindowed()
        w.update(7.0, T10)
        assertEquals(0.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `update exactly at cutoff boundary is included`() {
        val w = sumWindowed()
        w.update(8.0, T0)
        assertEquals(8.0, w.read(T10).sum, DELTA)
    }

    @Test
    fun `paired windowed works with axis selection`() {
        val w = SumStat().atX().windowed(duration = 10.seconds, slices = 10)
        w.update(2.0, 100.0, T3)
        w.update(3.0, 200.0, T9)
        assertEquals(5.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `vector windowed works with index selection`() {
        val w = SumStat().atIndex(1).windowed(duration = 10.seconds, slices = 10)
        w.update(doubleArrayOf(1.0, 4.0), T3)
        w.update(doubleArrayOf(1.0, 6.0), T9)
        assertEquals(10.0, w.read(T9).sum, DELTA)
    }

    @Test
    fun `discrete windowed only counts in-window keys`() {
        val w = com.eignex.kumulant.stat.cardinality.HyperLogLogStat(precision = 10)
            .windowed(duration = 10.seconds)
        w.update(1L, T0)
        w.update(2L, T3)
        w.update(3L, T9)
        w.update(4L, T10)
        val seen = w.read(T11).estimate
        assertTrue(seen in 2.0..4.0, "estimate=$seen")
    }

    @Test
    fun `windowed rejects invalid configuration`() {
        assertFailsWith<IllegalArgumentException> {
            SumStat().windowed(duration = Duration.ZERO)
        }
        assertFailsWith<IllegalArgumentException> {
            SumStat().windowed(duration = (-1).nanoseconds)
        }
        assertFailsWith<IllegalArgumentException> {
            SumStat().windowed(duration = 10.seconds, slices = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            SumStat().windowed(duration = 1.nanoseconds, slices = 2)
        }
    }

    @Test
    fun `a stateful operator inside a window keeps its state across slice rotations`() {
        val windowed = SumStat().diff(1).windowed(60.seconds)
        val plain = SumStat().diff(1)
        var t = 0L
        repeat(6) {
            windowed.update(it.toDouble(), t)
            plain.update(it.toDouble(), t)
            t += 8_000_000_000L
        }
        assertEquals(plain.read(t).sum, windowed.read(t).sum, DELTA)
    }

    @Test
    fun `updates resume after gaps longer than the window`() {
        for (concurrency in Concurrency.entries) {
            val stat = SumStat(concurrency).windowed(10.seconds, concurrency = concurrency)
            stat.update(1.0, T0)
            stat.update(7.0, T11)
            stat.update(9.0, T20)

            assertEquals(16.0, stat.read(T20).sum, DELTA, "mode=$concurrency")
        }
    }

    @Test
    fun `a distant forward timestamp contributes to its window`() {
        val stat = sumWindowed()
        val future = 60_003_000_000_000L
        stat.update(1.0, T0)
        stat.update(5.0, future)
        stat.update(7.0, future + 1_000_000_000L)

        assertEquals(12.0, stat.read(future + 1_000_000_000L).sum, DELTA)
    }

    @Test
    fun `identity transform preserves differences across window slices`() {
        val stat = Sum.specDiff().specTransform(X).specWindowed(60_000L).materialize()
        repeat(6) { stat.update(it.toDouble(), it * 8_000_000_000L) }

        assertEquals(5.0, stat.read(40_000_000_000L).sum, DELTA)
    }

    @Test
    fun `series decorators preserve differences across window slices`() {
        val decorators: List<(SeriesStat<SumResult>) -> SeriesStat<SumResult>> = listOf(
            { TransformValueStat(it) { value -> value } },
            { FilterSeriesStat(it) { true } },
            { it.withWeight(1.0) },
            { it.weightBy { 1.0 } },
            { it.asDiscrete().asSeries() },
            { it.atX().withFixedY(0.0) },
            { it.atY().withFixedX(0.0) },
            { FoldPairedStat(it) { x, _ -> x }.withFixedY(0.0) },
            { it.sample(1.0, 42L) },
        )
        for ((index, decorate) in decorators.withIndex()) {
            val stat = decorate(SumStat().diff()).windowed(60.seconds)
            repeat(6) { stat.update(it.toDouble(), it * 8_000_000_000L) }

            assertEquals(5.0, stat.read(40_000_000_000L).sum, DELTA, "decorator=$index")
        }
    }

    @Test
    fun `vector decorators preserve differences across window slices`() {
        val stat = TransformVectorStat(FilterVectorStat(SumStat().diff().atIndex(0)) { true }) {
            it.toDoubleArray()
        }.withWeight(1.0).weightBy { 1.0 }.sample(1.0, 42L).windowed(60.seconds)
        repeat(6) { stat.update(doubleArrayOf(it.toDouble()), it * 8_000_000_000L) }

        assertEquals(5.0, stat.read(40_000_000_000L).sum, DELTA)
    }

    @Test
    fun `vectorization preserves differences across window slices`() {
        val stat = VectorizedStat(2, SumStat().diff()).windowed(60.seconds)
        repeat(6) { stat.update(doubleArrayOf(it.toDouble(), 2.0 * it), it * 8_000_000_000L) }

        assertEquals(listOf(SumResult(5.0), SumResult(10.0)), stat.read(40_000_000_000L).results)
    }

    @Test
    fun `paired decorators preserve differences across window slices`() {
        val stat = TransformPairStat(
            FilterPairedStat(SumStat().diff().atX()) { _, _ -> true },
        ) { x, y -> x to y }.withWeight(1.0).weightBy { _, _ -> 1.0 }.sample(1.0, 42L).windowed(60.seconds)
        repeat(6) { stat.update(it.toDouble(), 0.0, it * 8_000_000_000L) }

        assertEquals(5.0, stat.read(40_000_000_000L).sum, DELTA)
    }

    @Test
    fun `discrete decorators preserve differences across window slices`() {
        val stat = TransformLongStat(
            FilterDiscreteStat(SumStat().diff().asDiscrete()) { true },
        ) { it.toDouble() }.withWeight(1.0).weightBy { 1.0 }.sample(1.0, 42L).windowed(60.seconds)
        repeat(6) { stat.update(it.toLong(), it * 8_000_000_000L) }

        assertEquals(5.0, stat.read(40_000_000_000L).sum, DELTA)
    }

    @Test
    fun `inert observations cannot rotate a live slice`() {
        for (weight in listOf(0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            val stat = sumWindowed()
            stat.update(5.0, T0)
            stat.update(99.0, T20, weight)

            assertEquals(5.0, stat.read(T0).sum, DELTA, "weight=$weight")
        }
    }

    @Test
    fun `a merge at a caller timestamp is visible to a read at that timestamp`() {
        val t = 1_700_000_000_000_000_000L
        val windowed = SumStat().windowed(60.seconds)
        windowed.update(1.0, t)
        windowed.merge(SumResult(5.0), t)
        assertEquals(6.0, windowed.read(t).sum, DELTA)
    }

    @Test
    fun `a merge older than the window is not counted`() {
        val t = 1_700_000_000_000_000_000L
        val windowed = SumStat().windowed(60.seconds)
        windowed.update(1.0, t)
        windowed.merge(SumResult(5.0), t - 120.seconds.inWholeNanoseconds)
        assertEquals(1.0, windowed.read(t).sum, DELTA)
    }

    @Test
    fun `merged snapshots expire in every window modality`() {
        val windows = listOf<Stat<SumResult>>(
            WindowedSeriesStat(10.seconds, 10, SumStat()),
            WindowedPairedStat(10.seconds, 10, SumStat().atX()),
            WindowedVectorStat(10.seconds, 10, SumStat().atIndex(0)),
            WindowedDiscreteStat(10.seconds, 10, SumStat().asDiscrete()),
        )
        for (window in windows) {
            window.merge(SumResult(5.0), T3)

            assertEquals(5.0, window.read(T9).sum, DELTA)
            assertEquals(0.0, window.read(T20).sum, DELTA)
        }
    }
}
