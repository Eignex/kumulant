package com.eignex.kumulant.stream

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.Stat
import com.eignex.kumulant.core.StatState
import com.eignex.util.concurrent.CellMode
import com.eignex.util.concurrent.ReferenceCell
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.time.Duration

// Window reads merge per-slice accumulators, bounding storage and expiration granularity.
// Concurrent rotation publishes a fresh slot via reference CAS; each stat keeps its own mode.
internal class SliceRing<R : Result, S : Stat<R>>(
    windowDuration: Duration,
    slices: Int,
    private val concurrency: Concurrency,
    private val factory: (Concurrency, Long) -> S,
) {
    private val sliceDurationNanos: Long
    val windowDurationNanos: Long

    private val ringMode: CellMode = concurrency.monotonicMode()

    init {
        require(slices > 0) { "SliceRing requires at least 1 slice" }
        windowDurationNanos = windowDuration.inWholeNanoseconds
        require(windowDurationNanos > 0L) { "SliceRing requires a positive duration" }
        sliceDurationNanos = windowDurationNanos / slices
        require(sliceDurationNanos > 0L) {
            "SliceRing requires at least 1ns per slice; decrease slices or increase duration"
        }
    }

    private class Slot<R : Result, S : Stat<R>>(val startNanos: Long, val stat: S)

    private val empty = Slot<R, S>(Long.MIN_VALUE, factory(concurrency, Long.MIN_VALUE))
    private val buckets: Array<ReferenceCell<Slot<R, S>>> = Array(slices) {
        ringMode.newReference(empty)
    }

    // The first representable timestamp may fall partway through a slice.
    private fun sliceStart(epoch: Long): Long {
        val start = epoch * sliceDurationNanos
        return if (epoch < 0L && start > 0L) Long.MIN_VALUE else start
    }

    private fun bucketIndex(timestampNanos: Long): Int = timestampNanos.floorDiv(sliceDurationNanos).mod(buckets.size)

    // A timestamp targeting a recycled slice has no writable slot.
    fun slotFor(timestampNanos: Long): S? {
        val expectedStart = sliceStart(timestampNanos.floorDiv(sliceDurationNanos))
        val bucketRef = buckets[bucketIndex(expectedStart)]
        while (true) {
            val currentSlot = bucketRef.load()
            if (currentSlot !== empty && currentSlot.startNanos == expectedStart) return currentSlot.stat
            if (currentSlot === empty || currentSlot.startNanos < expectedStart) {
                val newSlot = Slot<R, S>(expectedStart, factory(concurrency, expectedStart))
                if (bucketRef.compareAndSet(currentSlot, newSlot)) {
                    return newSlot.stat
                }
            } else {
                return null
            }
        }
    }

    fun mergeAt(timestampNanos: Long, values: R) {
        slotFor(timestampNanos)?.merge(values, timestampNanos)
    }

    fun forEachActive(timestampNanos: Long, action: (S) -> Unit) {
        val cutoff = (timestampNanos - windowDurationNanos).let { if (it > timestampNanos) Long.MIN_VALUE else it }
        // Order-sensitive merges concatenate slices. The inclusive cutoff can share a bucket
        // with the newest slice, so only visit the slot matching each logical epoch.
        for (epoch in cutoff.floorDiv(sliceDurationNanos)..timestampNanos.floorDiv(sliceDurationNanos)) {
            val start = sliceStart(epoch)
            if (start < cutoff) continue
            val slot = buckets[epoch.mod(buckets.size)].load()
            if (slot !== empty && slot.startNanos == start) action(slot.stat)
        }
    }

    fun reset() {
        for (bucketRef in buckets) {
            bucketRef.store(empty)
        }
    }

    /** The slices that have received data, oldest first. */
    fun export(): WindowState = WindowState(
        buckets.map { it.load() }
            .filter { it !== empty }
            .sortedBy { it.startNanos }
            .map { WindowSlice(it.startNanos, it.stat.exportState()) },
    )

    fun validate(state: WindowState) {
        val indices = state.slices.map { slice ->
            require(slice.startNanos == Long.MIN_VALUE || slice.startNanos.mod(sliceDurationNanos) == 0L) {
                "window slice start ${slice.startNanos} is not on a ${sliceDurationNanos}ns boundary"
            }
            factory(concurrency, slice.startNanos).validateState(slice.state)
            bucketIndex(slice.startNanos)
        }
        require(indices.toSet().size == indices.size) { "window slices overlap in a ring of ${buckets.size}" }
    }

    fun restore(state: WindowState) {
        validate(state)
        val restored = arrayOfNulls<Slot<R, S>>(buckets.size)
        for (slice in state.slices) {
            val stat = factory(concurrency, slice.startNanos).also { it.restoreState(slice.state) }
            restored[bucketIndex(slice.startNanos)] = Slot(slice.startNanos, stat)
        }
        for ((i, bucketRef) in buckets.withIndex()) {
            bucketRef.store(restored[i] ?: empty)
        }
    }
}

/** State of a sliding window: the slices that have received data, oldest first. */
@Serializable
@SerialName("WindowState")
internal data class WindowState(val slices: List<WindowSlice>) : StatState

/** One slice of a window: its epoch start and the state of its accumulator. */
@Serializable
internal data class WindowSlice(val startNanos: Long, val state: StatState)

// Shared by live adapters and wire specs: finer expiry requires proportionally more per-slice state.
internal const val DEFAULT_WINDOW_SLICES: Int = 10

// Unit-interval scaling composes with consumers that expect probabilities.
internal const val DEFAULT_TARGET_LOW: Double = 0.0

internal const val DEFAULT_TARGET_HIGH: Double = 1.0
