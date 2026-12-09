package com.eignex.kumulant.stat.summary

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isInertWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.resettableMode
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** Weighted sum snapshot. */
@Serializable
@SerialName("SumResult")
data class SumResult(
    /** Weighted running sum. */
    val sum: Double,
) : Result,
    StatState

/**
 * Weighted sum `Sum value*weight` over the stream.
 *
 * Uses naive floating-point addition. Rounding error depends on the number,
 * magnitude, and order of contributions; this is not a compensated sum.
 *
 * **Use cases:** totals, counters, gradient aggregation; the primitive
 * additive accumulator.
 *
 * **Memory:** O(1); a single double cell.
 *
 * **Update:** O(1) per observation.
 *
 * **Concurrency:** Single counter add per update; exact under every
 * [Concurrency] level. [Concurrency.HighWrite] switches the cell to a striped
 * adder (`DoubleAdder` on JVM) for higher throughput under heavy write
 * contention, trading a slower `read()` that sweeps all stripes.
 */
class SumStat(override val concurrency: Concurrency = Concurrency.None) : SeriesStat<SumResult> {

    private val mode = concurrency.resettableMode()
    private val value = mode.newDouble(0.0)

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isInertWeight()) return
        this.value.add(value * weight)
    }

    override fun read(timestampNanos: Long) = SumResult(value.load())

    override fun merge(values: SumResult, timestampNanos: Long) {
        value.add(values.sum)
    }

    override fun reset() {
        value.reset()
    }

    override fun exportState(): SumResult = read()

    override fun validateState(state: StatState) {
        state.requireState<SumResult>(this)
    }

    override fun restoreState(state: StatState) {
        value.restore(state.requireState<SumResult>(this).sum)
    }

    override fun create(concurrency: Concurrency?) = SumStat(concurrency ?: this.concurrency)
}
