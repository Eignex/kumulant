package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.DiscreteStat
import com.eignex.kumulant.core.PairedStat
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.Stat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.VectorStat
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.schema.runtime.StatGroup
import com.eignex.kumulant.stat.event.CrossingSlice
import com.eignex.kumulant.stat.event.CrossingStat
import com.eignex.kumulant.stat.quantile.ReservoirHistogramStat
import com.eignex.kumulant.stat.rate.CounterRateStat
import com.eignex.kumulant.stream.DEFAULT_WINDOW_SLICES
import com.eignex.kumulant.stream.SliceRing
import com.eignex.kumulant.stream.WindowState
import com.eignex.util.linalg.Vector
import com.eignex.util.random.deriveChildSeed
import kotlin.time.Duration

// Reads merge active slices; finer slices improve expiry granularity at a memory and merge cost.
internal fun <R : Result> SeriesStat<R>.windowed(
    duration: Duration,
    slices: Int = DEFAULT_WINDOW_SLICES,
    concurrency: Concurrency = Concurrency.None,
): SeriesStat<R> = windowedOutsideOrInside(duration, slices, concurrency) {
    WindowedSeriesStat(duration, slices, this, concurrency)
}

internal fun <R : Result> PairedStat<R>.windowed(
    duration: Duration,
    slices: Int = DEFAULT_WINDOW_SLICES,
    concurrency: Concurrency = Concurrency.None,
): PairedStat<R> = windowedOutsideOrInside(duration, slices, concurrency) {
    WindowedPairedStat(duration, slices, this, concurrency)
}

internal fun <R : Result> VectorStat<R>.windowed(
    duration: Duration,
    slices: Int = DEFAULT_WINDOW_SLICES,
    concurrency: Concurrency = Concurrency.None,
): VectorStat<R> = windowedOutsideOrInside(duration, slices, concurrency) {
    WindowedVectorStat(duration, slices, this, concurrency)
}

internal fun <R : Result> DiscreteStat<R>.windowed(
    duration: Duration,
    slices: Int = DEFAULT_WINDOW_SLICES,
    concurrency: Concurrency = Concurrency.None,
): DiscreteStat<R> = windowedOutsideOrInside(duration, slices, concurrency) {
    WindowedDiscreteStat(duration, slices, this, concurrency)
}

// Windowing the delegate preserves one operator state across slice rotations.
private inline fun <R : Result, S : Stat<R>> S.windowedOutsideOrInside(
    duration: Duration,
    slices: Int,
    concurrency: Concurrency,
    outside: () -> S,
): S = if (this is WindowsInside<*, *>) {
    @Suppress("UNCHECKED_CAST")
    (this as WindowsInside<R, S>).windowedInside(duration, slices, concurrency)
} else {
    outside()
}

// Adjacent slices have an order that independent shards do not.
internal fun <R : Result> Stat<R>.appendWindowSlice(slice: Stat<R>, timestampNanos: Long) {
    when {
        this is CounterRateStat && slice is CounterRateStat -> appendSlice(slice)
        this is CrossingStat && slice is CrossingSlice -> appendSlice(slice.exportState())
        this is StatGroup && slice is StatGroup -> appendSlice(slice, timestampNanos)
        else -> merge(slice.read(timestampNanos), timestampNanos)
    }
}

// Draws belong to an epoch. Reads, validation and lost rotation races must not advance its seed.
@Suppress("UNCHECKED_CAST")
internal fun <R : Result> SeriesStat<R>.createWindowSlice(mode: Concurrency, start: Long): SeriesStat<R> = when (this) {
    is CrossingStat -> CrossingSlice(level, mode) as SeriesStat<R>
    is ReservoirHistogramStat -> ReservoirHistogramStat(capacity, deriveChildSeed(seed, start), mode) as SeriesStat<R>
    is StatGroup -> createSlice(mode, start) as SeriesStat<R>
    else -> create(mode)
}

internal abstract class WindowedStat<R : Result, S : Stat<R>> : Stat<R> {
    protected abstract val template: S
    protected abstract val ring: SliceRing<R, S>

    final override fun read(timestampNanos: Long): R {
        val acc = template.create(concurrency = Concurrency.None)
        ring.forEachActive(timestampNanos) { acc.appendWindowSlice(it, timestampNanos) }
        return acc.read(timestampNanos)
    }

    final override fun validateMerge(values: R) = template.validateMerge(values)

    final override fun merge(values: R, timestampNanos: Long) {
        validateMerge(values)
        ring.mergeAt(timestampNanos, values)
    }

    final override fun reset() = ring.reset()

    final override fun exportState(): WindowState = ring.export()

    final override fun validateState(state: StatState) = ring.validate(state.requireState<WindowState>(this))

    final override fun restoreState(state: StatState) = ring.restore(state.requireState<WindowState>(this))
}

internal class WindowedSeriesStat<R : Result>(
    private val windowDuration: Duration,
    private val slices: Int,
    template: SeriesStat<R>,
    override val concurrency: Concurrency = Concurrency.None,
) : WindowedStat<R, SeriesStat<R>>(), SeriesStat<R> {

    protected override val template = template.create(concurrency = this.concurrency)
    protected override val ring = SliceRing<R, SeriesStat<R>>(
        windowDuration,
        slices,
        concurrency,
    ) { c, start -> this.template.createWindowSlice(c, start) }

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        ring.slotFor(timestampNanos)?.update(value, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): SeriesStat<R> =
        WindowedSeriesStat(windowDuration, slices, template, concurrency ?: this.concurrency)
}

internal class WindowedPairedStat<R : Result>(
    private val windowDuration: Duration,
    private val slices: Int,
    template: PairedStat<R>,
    override val concurrency: Concurrency = Concurrency.None,
) : WindowedStat<R, PairedStat<R>>(), PairedStat<R> {

    protected override val template = template.create(concurrency = this.concurrency)
    protected override val ring = SliceRing<R, PairedStat<R>>(
        windowDuration,
        slices,
        concurrency,
    ) { c, _ -> this.template.create(c) }

    override fun update(x: Double, y: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        ring.slotFor(timestampNanos)?.update(x, y, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): PairedStat<R> =
        WindowedPairedStat(windowDuration, slices, template, concurrency ?: this.concurrency)
}

internal class WindowedDiscreteStat<R : Result>(
    private val windowDuration: Duration,
    private val slices: Int,
    template: DiscreteStat<R>,
    override val concurrency: Concurrency = Concurrency.None,
) : WindowedStat<R, DiscreteStat<R>>(), DiscreteStat<R> {

    protected override val template = template.create(concurrency = this.concurrency)
    protected override val ring = SliceRing<R, DiscreteStat<R>>(
        windowDuration,
        slices,
        concurrency,
    ) { c, _ -> this.template.create(c) }

    override fun update(value: Long, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        ring.slotFor(timestampNanos)?.update(value, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): DiscreteStat<R> =
        WindowedDiscreteStat(windowDuration, slices, template, concurrency ?: this.concurrency)
}

internal class WindowedVectorStat<R : Result>(
    private val windowDuration: Duration,
    private val slices: Int,
    template: VectorStat<R>,
    override val concurrency: Concurrency = Concurrency.None,
) : WindowedStat<R, VectorStat<R>>(), VectorStat<R> {

    protected override val template = template.create(concurrency = this.concurrency)
    protected override val ring = SliceRing<R, VectorStat<R>>(
        windowDuration,
        slices,
        concurrency,
    ) { c, _ -> this.template.create(c) }

    override fun update(vector: Vector, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        ring.slotFor(timestampNanos)?.update(vector, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): VectorStat<R> =
        WindowedVectorStat(windowDuration, slices, template, concurrency ?: this.concurrency)
}
