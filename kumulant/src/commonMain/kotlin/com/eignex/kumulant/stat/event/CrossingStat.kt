package com.eignex.kumulant.stat.event

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.monotonicMode
import com.eignex.kumulant.stream.resettableMode
import com.eignex.util.concurrent.casMax
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** Counts of upward and downward crossings of a fixed level. */
@Serializable
@SerialName("CrossingResult")
data class CrossingResult(
    /** Level the input stream was compared against. */
    val level: Double,
    /** Number of strict transitions from `value < level` to `value >= level`. */
    val upCrossings: Long,
    /** Number of strict transitions from `value >= level` to `value < level`. */
    val downCrossings: Long,
    /**
     * Whether the last observed value was at or above [level], or `null` before any observation.
     *
     * Carried so a merge into a stat with no baseline of its own can continue from the side the
     * snapshot left off on, instead of spending its next update establishing one afresh and losing
     * the crossing that update represents.
     */
    val endedAtOrAboveLevel: Boolean? = null,
) : Result,
    StatState

/**
 * Counts strict upward and downward crossings of a configured [level].
 *
 * The very first update establishes the baseline side and is not counted as a
 * crossing. Subsequent updates increment [CrossingResult.upCrossings] when the
 * value transitions from below to at-or-above [level], and
 * [CrossingResult.downCrossings] on the reverse.
 *
 * Merging independent shards adds counts without a transition between shards.
 * Windows concatenate slices in time order and include transitions at the joins.
 *
 * **Use cases:** alarm/recovery counting, level-crossing diagnostics, frequency
 * estimation of band-limited signals.
 *
 * **Memory:** O(1); three cells plus a baseline flag.
 *
 * **Update:** O(1).
 *
 * **Concurrency:** Per-cell atomics with bounded drift (category 1).
 * Concurrent updates may briefly observe the previous side as stale and either
 * over- or under-count by a small amount; the counts themselves are monotonic.
 */
class CrossingStat(
    /** The level to compare against. */
    val level: Double,
    override val concurrency: Concurrency = Concurrency.None,
) : SeriesStat<CrossingResult> {

    private val mode = concurrency.monotonicMode()
    private val additive = concurrency.resettableMode()
    private val initialized = mode.newLong(0L)
    private val lastSide = mode.newLong(0L)
    private val ups = additive.newLong(0L)
    private val downs = additive.newLong(0L)

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        // Non-positive rather than merely inert: an extremum or event trace has no inverse, so a
        // downdate would run forwards as an ordinary observation. See Stat.
        if (weight.isNotPositiveWeight()) return
        val side = if (value >= level) 1L else 0L
        if (initialized.addAndGet(1L) == 1L) {
            lastSide.store(side)
            return
        }
        val prev = lastSide.load()
        if (prev != side) {
            if (side == 1L) ups.add(1L) else downs.add(1L)
            lastSide.store(side)
        }
    }

    override fun validateMerge(values: CrossingResult) {
        // The counts only mean anything against the level they were measured at: folding a snapshot
        // taken at another level in would report crossings of a different predicate as this one's.
        require(values.level == level) { "merge level ${values.level} != $level" }
    }

    override fun merge(values: CrossingResult, timestampNanos: Long) {
        validateMerge(values)
        ups.add(values.upCrossings)
        downs.add(values.downCrossings)
        // An established baseline belongs to the live stream. The snapshot belongs to a parallel
        // shard, whose ending side cannot be ordered against the local one.
        val endedAbove = values.endedAtOrAboveLevel ?: return
        if (initialized.load() == 0L) {
            lastSide.store(if (endedAbove) 1L else 0L)
            casMax(initialized, 1L)
        }
    }

    internal fun appendSlice(values: CrossingResult) {
        val end = values.endedAtOrAboveLevel
        if (end != null) {
            // Each crossing flips sides, so parity recovers the first side without storing it.
            val odd = (values.upCrossings + values.downCrossings) % 2L != 0L
            val start = end xor odd
            if (initialized.load() != 0L && start != (lastSide.load() == 1L)) {
                if (start) ups.add(1L) else downs.add(1L)
            }
            lastSide.store(if (end) 1L else 0L)
            initialized.store(1L)
        }
        ups.add(values.upCrossings)
        downs.add(values.downCrossings)
    }

    override fun reset() {
        initialized.store(0L)
        lastSide.store(0L)
        ups.reset()
        downs.reset()
    }

    override fun exportState(): CrossingResult = read()

    override fun validateState(state: StatState) {
        validateMerge(state.requireState<CrossingResult>(this))
    }

    // Only whether the first update has happened matters, not how many there were.
    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as CrossingResult
        val side = restored.endedAtOrAboveLevel
        initialized.store(if (side == null) 0L else 1L)
        lastSide.store(if (side == true) 1L else 0L)
        ups.restore(restored.upCrossings)
        downs.restore(restored.downCrossings)
    }

    override fun read(timestampNanos: Long) = CrossingResult(
        level = level,
        upCrossings = ups.load(),
        downCrossings = downs.load(),
        endedAtOrAboveLevel = if (initialized.load() == 0L) null else lastSide.load() == 1L,
    )

    override fun create(concurrency: Concurrency?) = CrossingStat(level, concurrency ?: this.concurrency)
}
