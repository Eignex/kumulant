package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.Stat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.monotonicMode
import kotlin.time.Duration

// The first sample seeds 1 above high and 0 otherwise; later deadband samples retain the state.
// Every accepted update forwards the current state. Inert weights preserve it.
// Per-cell atomics permit bounded drift in transition order under contention.

internal fun <R : Result> SeriesStat<R>.hysteresis(low: Double, high: Double): SeriesStat<R> =
    HysteresisSeriesStat(this, low, high)

internal class HysteresisSeriesStat<R : Result>(
    private val delegate: SeriesStat<R>,
    private val low: Double,
    private val high: Double,
) : SeriesStat<R>,
    WindowsInside<R, SeriesStat<R>>,
    ForwardingStat<R>(delegate) {

    init {
        require(low <= high) { "hysteresis low ($low) must be <= high ($high)" }
    }

    private val mode = delegate.concurrency.monotonicMode()
    private val state = mode.newLong(STATE_UNSET)

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        // Non-positive rather than merely inert: the latched state has no inverse, so a downdate
        // would move it as an ordinary observation. See Stat.
        if (weight.isNotPositiveWeight()) return
        val current = state.load()
        val next = when {
            value > high -> STATE_HIGH
            value < low -> STATE_LOW
            current == STATE_UNSET -> STATE_LOW
            else -> current
        }
        state.store(next)
        delegate.update(if (next == STATE_HIGH) 1.0 else 0.0, timestampNanos, weight)
    }

    override fun reset() {
        delegate.reset()
        state.store(STATE_UNSET)
    }

    override fun exportState(): HysteresisState {
        val latched = state.load()
        return HysteresisState(if (latched == STATE_UNSET) null else latched == STATE_HIGH, delegate.exportState())
    }

    override fun validateState(state: StatState) = delegate.validateState(state.requireState<HysteresisState>(this).inner)

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as HysteresisState
        delegate.restoreState(restored.inner)
        this.state.store(
            when (restored.high) {
                null -> STATE_UNSET
                true -> STATE_HIGH
                false -> STATE_LOW
            },
        )
    }

    override fun windowedInside(duration: Duration, slices: Int, concurrency: Concurrency): SeriesStat<R> =
        HysteresisSeriesStat(delegate.windowed(duration, slices, concurrency), low, high)

    override fun create(concurrency: Concurrency?): SeriesStat<R> =
        HysteresisSeriesStat(delegate.create(concurrency), low, high)

    companion object {
        private const val STATE_UNSET: Long = -1L
        private const val STATE_LOW: Long = 0L
        private const val STATE_HIGH: Long = 1L
    }
}
