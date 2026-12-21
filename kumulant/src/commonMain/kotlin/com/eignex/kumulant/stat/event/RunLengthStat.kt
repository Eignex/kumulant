package com.eignex.kumulant.stat.event

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.serializedLock
import com.eignex.util.concurrent.guarded
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** Current and longest consecutive truthy-run lengths. */
@Serializable
@SerialName("RunLengthResult")
data class RunLengthResult(
    /** Length of the current run; reset to zero when the input was last falsy. */
    val current: Long,
    /** Longest run observed so far. */
    val longest: Long,
    /**
     * Length of the run this stream *opened* with, before its first falsy value.
     *
     * Only [RunLengthStat.merge] needs it, and it is what makes that merge correct: concatenating
     * two streams can create a run spanning the join, whose length is the left stream's *trailing*
     * run plus the right stream's *leading* one.
     */
    val leading: Long = current,
    /**
     * False while the stream has been one unbroken run, i.e. [leading] covers all of it.
     *
     * Needed because concatenation only extends the leading and trailing runs through a stream that
     * never broke; otherwise they are pinned by the falsy value that broke it.
     */
    val anyFalsy: Boolean = false,
) : Result,
    StatState

/**
 * Tracks the length of the current consecutive truthy run and the longest
 * observed run. A value is treated as truthy when it is non-zero and not NaN;
 * compose with `.transform(...)` upstream to project arbitrary predicates onto
 * `0.0` / `1.0` before they reach the stat.
 *
 * **Use cases:** streak length, "consecutive failed checks", run-length encoding.
 *
 * **Memory:** O(1); three lengths, a flag, and a lock.
 *
 * **Update:** O(1).
 *
 * **Concurrency:** All concurrent modes serialize updates and merges with reads.
 * Run lengths depend on lock acquisition order.
 */
class RunLengthStat(override val concurrency: Concurrency = Concurrency.None) : SeriesStat<RunLengthResult> {

    private val lock = concurrency.serializedLock()
    private var current = 0L
    private var longest = 0L
    private var leading = 0L
    private var anyFalsy = false

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            if (value != 0.0 && !value.isNaN()) {
                current++
                longest = maxOf(longest, current)
                if (!anyFalsy) leading = current
            } else {
                current = 0L
                anyFalsy = true
            }
        }
    }

    override fun merge(values: RunLengthResult, timestampNanos: Long) = lock.guarded {
        // Only the trailing and leading runs can join across the boundary.
        longest = maxOf(longest, values.longest, current + values.leading)
        current = if (values.anyFalsy) values.current else current + values.current
        if (!anyFalsy) leading += values.leading
        anyFalsy = anyFalsy || values.anyFalsy
    }

    override fun reset() = lock.guarded {
        current = 0L
        longest = 0L
        leading = 0L
        anyFalsy = false
    }

    override fun exportState(): RunLengthResult = read()

    override fun validateState(state: StatState) {
        state.requireState<RunLengthResult>(this)
    }

    override fun restoreState(state: StatState) {
        val restored = state.requireState<RunLengthResult>(this)
        lock.guarded {
            current = restored.current
            longest = restored.longest
            leading = restored.leading
            anyFalsy = restored.anyFalsy
        }
    }

    override fun read(timestampNanos: Long) = lock.guarded {
        RunLengthResult(current, longest, leading, anyFalsy)
    }

    override fun create(concurrency: Concurrency?) = RunLengthStat(concurrency ?: this.concurrency)
}
