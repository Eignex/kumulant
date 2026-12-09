package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.Stat
import com.eignex.kumulant.core.StatState

/**
 * Base for a wrapper that forwards merge, reset and read to the stat it wraps.
 *
 * Unlike `by` delegation it leaves [create] and the restore members abstract, so the compiler makes
 * every wrapper say what its state is instead of silently exporting only the wrapped stat's.
 */
internal abstract class ForwardingStat<R : Result>(private val wrapped: Stat<R>) : Stat<R> {
    override val concurrency: Concurrency get() = wrapped.concurrency

    override fun validateMerge(values: R) = wrapped.validateMerge(values)

    override fun merge(values: R, timestampNanos: Long) = wrapped.merge(values, timestampNanos)

    override fun reset() = wrapped.reset()

    override fun read(timestampNanos: Long): R = wrapped.read(timestampNanos)

    abstract override fun exportState(): StatState

    abstract override fun validateState(state: StatState)

    abstract override fun restoreState(state: StatState)
}

/** A [ForwardingStat] that keeps nothing between updates, so its state is the wrapped stat's. */
internal abstract class StatelessWrapper<R : Result>(private val wrapped: Stat<R>) : ForwardingStat<R>(wrapped) {
    final override fun exportState(): StatState = wrapped.exportState()

    final override fun validateState(state: StatState) = wrapped.validateState(state)

    final override fun restoreState(state: StatState) = wrapped.restoreState(state)
}
