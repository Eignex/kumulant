package com.eignex.kumulant.core

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * State of a [Restorable], as returned by [Restorable.exportState]: the least a fresh instance
 * needs to continue the stream.
 *
 * Implementations are `@Serializable` classes with typed fields, so any serialization format can
 * persist them. Decode one polymorphically with
 * [statStateModule][com.eignex.kumulant.schema.statStateModule], which registers every state the
 * library exports. A [Result] that carries enough to continue implements this interface and is
 * its stat's state, even when restoring rebuilds internals from it with rounding. Timestamps in
 * a state are on the clock the stat was fed. Bandit states implement it too and nest their arms'
 * stat states.
 */
interface StatState

/**
 * State transfer between instances built from the same configuration, for persisting a live
 * stat or [bandit][com.eignex.kumulant.bandit.Bandit] and continuing it later.
 *
 * After `restored.restoreState(original.exportState())`, where `restored` is a fresh instance built
 * from the same spec, later updates and reads on `restored` behave like the same sequence on
 * `original` up to floating-point rounding. Unlike [Stat.merge], which may approximate, a restore
 * replaces the state and never combines it. Random number streams generally restart on restore.
 * [ReservoirHistogramStat][com.eignex.kumulant.stat.quantile.ReservoirHistogramStat] derives
 * draws from its seed and restored observation count. A restored bandit draws from the random
 * source it was built with.
 *
 * States nest like the stats: a container exports its own state together with its children's,
 * and a stateless wrapper exports its inner stat's state.
 *
 * @sample com.eignex.kumulant.samples.persistAndRestore
 * @sample com.eignex.kumulant.samples.persistAndRestoreBandit
 */
interface Restorable {
    /**
     * Return the state the next update and read depend on. Locking stats hold the lock their
     * updates take, so the state is never half updated. Lock-free cells give the same consistency
     * as [Stat.read], and bandits the same as their snapshot.
     */
    fun exportState(): StatState

    /**
     * Check that [state] matches this instance's structure and configuration without changing it.
     * Containers check every child. Throws [IllegalArgumentException] on a mismatch.
     */
    fun validateState(state: StatState)

    /**
     * Replace the current state with [state]. The whole state is validated first, so a mismatched
     * state throws [IllegalArgumentException] and leaves this instance unchanged.
     * Requires exclusive access: no update, read or merge may run concurrently.
     */
    fun restoreState(state: StatState)
}

/**
 * State of a fan-out container whose children are addressed by position, in child order.
 */
@Serializable
@SerialName("StateList")
data class StateList(
    /** Child states, in the order of the container's children. */
    val states: List<StatState>,
) : StatState

internal inline fun <reified S : StatState> StatState.requireState(owner: Any): S {
    require(this is S) {
        "${owner::class.simpleName} cannot restore ${this::class.simpleName}; expected ${S::class.simpleName}"
    }
    return this
}

internal fun exportChildren(children: List<Restorable>): StateList = StateList(children.map { it.exportState() })

internal fun Restorable.validateChildren(state: StatState, children: List<Restorable>) {
    val states = state.requireState<StateList>(this).states
    require(states.size == children.size) {
        "${this::class.simpleName} expected ${children.size} child states, got ${states.size}"
    }
    for (i in children.indices) children[i].validateState(states[i])
}

// Every child is validated before any is restored, so a mismatch leaves all of them unchanged.
internal fun Restorable.restoreChildren(state: StatState, children: List<Restorable>) {
    validateChildren(state, children)
    val states = (state as StateList).states
    for (i in children.indices) children[i].restoreState(states[i])
}
