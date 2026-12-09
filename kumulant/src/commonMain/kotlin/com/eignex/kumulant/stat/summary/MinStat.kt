package com.eignex.kumulant.stat.summary

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.monotonicMode
import com.eignex.util.concurrent.casMin
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** Running minimum of a stream. */
@Serializable
@SerialName("MinResult")
data class MinResult(
    /** Running minimum value. */
    val min: Double,
) : Result,
    StatState

/**
 * Tracks the minimum value seen across a stream.
 *
 * **Use cases:** latency floors, smallest-seen monitoring, range computation
 * (paired with [MaxStat] or directly via [RangeStat]).
 *
 * **Memory:** O(1); a single double cell.
 *
 * **Update:** O(1) per observation.
 *
 * **Concurrency:** Single-cell CAS-min loop; exact under every
 * [Concurrency] level. The CAS retry naturally serialises racing writers
 * without a lock.
 */
class MinStat(override val concurrency: Concurrency = Concurrency.None) : SeriesStat<MinResult> {

    private val mode = concurrency.monotonicMode()
    private val value = mode.newDouble(Double.POSITIVE_INFINITY)

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        // Non-positive rather than merely inert: an extremum or event trace has no inverse, so a
        // downdate would run forwards as an ordinary observation. See Stat.
        if (weight.isNotPositiveWeight()) return
        casMin(this.value, value)
    }

    override fun merge(values: MinResult, timestampNanos: Long) {
        casMin(value, values.min)
    }

    override fun reset() {
        value.store(Double.POSITIVE_INFINITY)
    }

    override fun exportState(): MinResult = read()

    override fun validateState(state: StatState) {
        state.requireState<MinResult>(this)
    }

    override fun restoreState(state: StatState) {
        value.store(state.requireState<MinResult>(this).min)
    }

    override fun read(timestampNanos: Long) = MinResult(value.load())

    override fun create(concurrency: Concurrency?) = MinStat(concurrency ?: this.concurrency)
}
