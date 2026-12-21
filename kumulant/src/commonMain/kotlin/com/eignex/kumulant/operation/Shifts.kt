package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stat.decay.elapsedNanos
import com.eignex.kumulant.stream.NANOS_PER_SECOND
import com.eignex.kumulant.stream.serializedLock
import com.eignex.util.concurrent.guarded
import kotlin.time.Duration

// Lag and diff are a fold over the self-lagged pair (value, value k updates ago): the first k
// updates warm the ring before forwarding begins. Derivative needs one previous sample and
// drops non-positive time deltas. Inert weights preserve the stored history.

internal fun <R : Result> SeriesStat<R>.lag(k: Int): SeriesStat<R> =
    FoldPairedStat(this) { _, past -> past }.withSelfLag(k)

internal fun <R : Result> SeriesStat<R>.diff(k: Int = 1): SeriesStat<R> =
    FoldPairedStat(this) { value, past -> value - past }.withSelfLag(k)

// Time differences are converted from nanoseconds to seconds; coincident timestamps are dropped.
internal fun <R : Result> SeriesStat<R>.derivative(): SeriesStat<R> = DerivativeSeriesStat(this)

internal class DerivativeSeriesStat<R : Result>(private val delegate: SeriesStat<R>) :
    SeriesStat<R>,
    WindowsInside<R, SeriesStat<R>>,
    ForwardingStat<R>(delegate) {

    private val lock = delegate.concurrency.serializedLock()
    private var initialized = false
    private var lastValue = 0.0
    private var lastTimestamp = 0L

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            if (initialized && timestampNanos < lastTimestamp) return@guarded
            if (initialized && timestampNanos > lastTimestamp) {
                val elapsed = elapsedNanos(timestampNanos, lastTimestamp)
                val rate = (value - lastValue) * NANOS_PER_SECOND / elapsed
                delegate.update(rate, timestampNanos, weight)
            }
            // At equal timestamps the last arrival supplies the next reference.
            initialized = true
            lastValue = value
            lastTimestamp = timestampNanos
        }
    }

    override fun reset() = lock.guarded {
        delegate.reset()
        initialized = false
    }

    override fun exportState(): DerivativeState = lock.guarded {
        val reference = if (initialized) TimedValue(lastValue, lastTimestamp) else null
        DerivativeState(reference, delegate.exportState())
    }

    override fun validateState(state: StatState) =
        delegate.validateState(state.requireState<DerivativeState>(this).inner)

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as DerivativeState
        lock.guarded {
            delegate.restoreState(restored.inner)
            val reference = restored.reference
            initialized = reference != null
            lastValue = reference?.value ?: 0.0
            lastTimestamp = reference?.timestampNanos ?: 0L
        }
    }

    override fun windowedInside(duration: Duration, slices: Int, concurrency: Concurrency): SeriesStat<R> =
        DerivativeSeriesStat(delegate.windowed(duration, slices, concurrency))

    override fun create(concurrency: Concurrency?): SeriesStat<R> = DerivativeSeriesStat(delegate.create(concurrency))
}
