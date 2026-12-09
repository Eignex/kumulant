package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Restorable
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.math.splitmix64
import com.eignex.kumulant.stream.monotonicMode
import com.eignex.util.random.deriveChildSeed

internal fun checkEvery(every: Int) = require(every >= 1) { "throttle every must be >= 1, got $every" }

internal fun checkRate(rate: Double) = require(rate in 0.0..1.0) { "sample rate must be in [0, 1], got $rate" }

/** How a gated wrapper decides which updates reach its delegate; opened once per stat instance. */
internal sealed interface GatePolicy {
    fun open(concurrency: Concurrency): UpdateGate
}

internal class ThrottlePolicy(private val every: Int) : GatePolicy {
    init {
        checkEvery(every)
    }

    override fun open(concurrency: Concurrency): UpdateGate = ThrottleGate(every, concurrency)
}

internal class SamplePolicy(private val rate: Double, private val seed: Long) : GatePolicy {
    init {
        checkRate(rate)
    }

    override fun open(concurrency: Concurrency): UpdateGate = SampleGate(rate, seed, concurrency)
}

// Wrappers must reset the gate and drop inert weights before pass() to preserve its phase.
internal interface UpdateGate {
    /** True when this update is forwarded. */
    fun pass(): Boolean

    /** Clears the gate's phase, so the next update is counted as the first. */
    fun reset()

    /** The policy for an independent copy of the owning stat. */
    fun childPolicy(): GatePolicy

    /** Updates counted since the last forwarded one, or 0 where the gate keeps no position. */
    fun phase(): Long

    /** Checks that [phase] is one this gate can be at. */
    fun validatePhase(phase: Long)

    fun restorePhase(phase: Long)
}

internal fun UpdateGate.export(inner: Restorable): GateState = GateState(phase(), inner.exportState())

internal fun UpdateGate.validate(owner: Any, state: StatState, inner: Restorable) {
    val restored = state.requireState<GateState>(owner)
    validatePhase(restored.phase)
    inner.validateState(restored.inner)
}

internal fun UpdateGate.restore(owner: Any, state: StatState, inner: Restorable) {
    validate(owner, state, inner)
    val restored = state as GateState
    inner.restoreState(restored.inner)
    restorePhase(restored.phase)
}

private class ThrottleGate(private val every: Int, concurrency: Concurrency) : UpdateGate {
    private val tick = concurrency.monotonicMode().newLong(0L)

    override fun pass(): Boolean = tick.addAndGet(1L) % every == 0L

    override fun reset() = tick.store(0L)

    override fun childPolicy(): GatePolicy = ThrottlePolicy(every)

    override fun phase(): Long = tick.load() % every

    override fun validatePhase(phase: Long) =
        require(phase in 0L until every) { "throttle phase $phase is outside 0 until $every" }

    override fun restorePhase(phase: Long) = tick.store(phase)
}

// Counter-derived draws support concurrent updates and independent child streams.
private class SampleGate(private val rate: Double, private val seed: Long, concurrency: Concurrency) : UpdateGate {
    private val mode = concurrency.monotonicMode()
    private val draws = mode.newLong(0L)
    private val copies = mode.newLong(0L)

    override fun pass(): Boolean = unitDraw(seed + draws.addAndGet(1L)) < rate

    override fun reset() = draws.store(0L)

    // Distinct on every call; see deriveChildSeed.
    override fun childPolicy(): GatePolicy = SamplePolicy(rate, deriveChildSeed(seed, copies.addAndGet(1L)))

    // Draws are random and not state: a restored gate continues from its own stream.
    override fun phase(): Long = 0L

    override fun validatePhase(phase: Long) = require(phase == 0L) { "sample gate phase must be 0, got $phase" }

    override fun restorePhase(phase: Long) = Unit
}

// The top 53 bits fit the Double significand and keep the draw strictly below 1.
private fun unitDraw(state: Long): Double = (splitmix64(state) ushr 11).toDouble() / (1L shl 53).toDouble()
