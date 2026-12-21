package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.stream.monotonicMode
import com.eignex.kumulant.stream.serializedLock
import com.eignex.util.concurrent.guarded

internal class LagBuffer(private val k: Int, concurrency: Concurrency) {
    private val mode = concurrency.monotonicMode()
    private val lock = concurrency.serializedLock()
    private val tick = mode.newLong(0L)
    private val ring = mode.newDoubleArray(k)

    // The ring exchange and forwarding share a lock so writers cannot observe an unfilled slot
    // or forward a pending observation after a reset. Inert weights must not enter future history.
    inline fun update(value: Double, weight: Double, emit: (Double) -> Unit) {
        // Non-positive rather than merely inert: this order-dependent recurrence has no inverse, so
        // a downdate would run forwards as an ordinary observation. See Stat.
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            val n = tick.addAndGet(1L)
            val slot = ((n - 1L) % k).toInt()
            val past = ring.load(slot)
            ring.store(slot, value)
            if (n > k) emit(past)
        }
    }

    // A checkpoint must pair the history with the delegate at the same tick.
    inline fun export(exportDelegate: () -> StatState): LagState = lock.guarded {
        val n = tick.load()
        val held = minOf(n, k.toLong()).toInt()
        val history = List(held) { i -> ring.load(((n - held + i) % k).toInt()) }
        LagState(history, exportDelegate())
    }

    fun validate(history: List<Double>) =
        require(history.size <= k) { "lag history holds ${history.size} values, more than $k" }

    // Restarting the tick at the history length lays the values out in the slots they would fill.
    inline fun restore(history: List<Double>, restoreDelegate: () -> Unit) = lock.guarded {
        validate(history)
        restoreDelegate()
        tick.store(history.size.toLong())
        for (i in 0 until k) ring.store(i, history.getOrElse(i) { 0.0 })
    }

    inline fun reset(resetDelegate: () -> Unit) = lock.guarded {
        resetDelegate()
        tick.store(0L)
        for (i in 0 until k) ring.store(i, 0.0)
    }
}
