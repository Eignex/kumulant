package com.eignex.kumulant.stat.rate

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stat.StatDefaults
import com.eignex.kumulant.stream.firstWriterMode
import com.eignex.kumulant.stream.serializedLock
import com.eignex.kumulant.stream.welfordMode
import com.eignex.util.concurrent.casMin
import com.eignex.util.concurrent.guarded
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** State of a [CounterRateStat]: the accumulated increase, when it started, and the last sample. */
@Serializable
@SerialName("CounterRateState")
internal data class CounterRateState(
    val totalDelta: Double,
    /** Epoch timestamp the increase is measured from; null before any increase or sample. */
    val startTimestampNanos: Long?,
    /** Last counter value; null before the first sample. */
    val lastCounter: Double?,
    /** Epoch timestamp of [lastCounter]. */
    val lastTimestampNanos: Long,
) : StatState

/**
 * Rate derived from a monotonic counter stream.
 *
 * Each update is interpreted as an absolute counter sample (for example
 * `requests_total`). The stat advances a high-water-mark counter; the running
 * total is the sum of all forward increments. The rate at read time is
 * `totalDelta / (readTs - startTs)`.
 *
 * Ordering is by **counter value**, not timestamp. Two writers submitting
 * samples with overlapping timestamps work fine as long as their counter
 * values are globally monotonic (e.g. each pulled from a shared `AtomicLong`).
 * An explicit reset (counter decrease with [treatDecreaseAsReset]) re-anchors
 * the start window to the post-reset timestamp.
 *
 * **Use cases:** scraping monotonic counters (Prometheus `*_total` metrics,
 * OS counter readings, replicated request counts). Pair with a Prometheus-style
 * scraper that periodically samples an external counter.
 *
 * **Memory:** O(1); total delta + start timestamp + `(lastCounter, lastTs)`.
 *
 * **Update:** O(1) per observation under the per-stat lock.
 *
 * **Concurrency:** Body locked under any concurrent [Concurrency] level
 * (no-op under [Concurrency.None]); safe under any number of concurrent
 * writers without external synchronisation. Forward-progressing samples
 * advance the high-water mark; decreases either reset (when
 * [treatDecreaseAsReset]) or drop silently. The start timestamp converges to
 * the earliest observed predecessor via CAS-loop-min.
 */
class CounterRateStat(
    override val concurrency: Concurrency = Concurrency.None,
    /** When `true` (default), a counter decrease is interpreted as a reset and
     *  the new sample value is counted as post-reset progress. Set to `false`
     *  to drop decreases entirely; the right choice when the underlying
     *  counter never resets and multiple writers may submit samples out of
     *  value order. */
    val treatDecreaseAsReset: Boolean = StatDefaults.COUNTER_RATE_TREAT_DECREASE_AS_RESET,
) : SeriesStat<RateResult> {

    private val lock = concurrency.serializedLock()
    private val mode = concurrency.welfordMode()

    // All access is under lock, and counter decreases require exact replacement.
    private val totalDelta = mode.newDouble(0.0)

    // Long.MAX_VALUE marks an unset start, so electing the earliest stamp is a plain CAS-min.
    private val startTimestampNanos = concurrency.firstWriterMode().newLong(Long.MAX_VALUE)
    private val lastCounter = mode.newDouble(Double.NaN)
    private val lastTimestampNanos = mode.newLong(Long.MIN_VALUE)

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        // Only positive finite weights advance the high-water mark, preserving future counter deltas.
        if (weight.isNotPositiveWeight()) return
        lock.guarded { updateLocked(value, timestampNanos, weight) }
    }

    private fun updateLocked(value: Double, timestampNanos: Long, weight: Double) {
        val previousCounter = lastCounter.load()
        val previousTimestamp = lastTimestampNanos.load()

        if (previousCounter.isNaN()) {
            lastCounter.store(value)
            lastTimestampNanos.store(timestampNanos)
            casMin(startTimestampNanos, timestampNanos)
            return
        }

        when {
            value >= previousCounter -> {
                val scaledDelta = ((value - previousCounter) * weight).coerceAtLeast(0.0)
                if (scaledDelta > 0.0) {
                    totalDelta.add(scaledDelta)
                    casMin(startTimestampNanos, previousTimestamp)
                }
                lastCounter.store(value)
                lastTimestampNanos.store(timestampNanos)
            }

            treatDecreaseAsReset -> {
                // Every decrease, including a reset to zero, resets the total and time anchor together.
                // Both describe the same post-reset interval.
                totalDelta.store((value * weight).coerceAtLeast(0.0))
                startTimestampNanos.store(timestampNanos)
                lastCounter.store(value)
                lastTimestampNanos.store(timestampNanos)
            }
            // Decrease with treatDecreaseAsReset=false: drop without touching
            // lastCounter/lastTimestampNanos so the next forward update computes its
            // delta against the true high-water mark.
        }
    }

    override fun create(concurrency: Concurrency?) =
        CounterRateStat(concurrency ?: this.concurrency, treatDecreaseAsReset)

    override fun read(timestampNanos: Long): RateResult = lock.guarded {
        val start = if (startTimestampNanos.load() == Long.MAX_VALUE) {
            timestampNanos
        } else {
            startTimestampNanos.load()
        }
        RateResult(
            startTimestampNanos = start,
            totalValue = totalDelta.load(),
            timestampNanos = timestampNanos,
        )
    }

    override fun merge(values: RateResult, timestampNanos: Long) = lock.guarded {
        totalDelta.add(values.totalValue)

        // See RateStat.merge: an untouched shard reports its read timestamp as the start and so has no
        // window to adopt, but a zero total does not imply an untouched shard.
        if (values.totalValue == 0.0 && values.startTimestampNanos >= values.timestampNanos) return@guarded

        casMin(startTimestampNanos, values.startTimestampNanos)
    }

    override fun exportState(): StatState = lock.guarded {
        val start = startTimestampNanos.load()
        val last = lastCounter.load()
        CounterRateState(
            totalDelta = totalDelta.load(),
            startTimestampNanos = if (start == Long.MAX_VALUE) null else start,
            lastCounter = if (last.isNaN()) null else last,
            lastTimestampNanos = lastTimestampNanos.load(),
        )
    }

    override fun validateState(state: StatState) {
        state.requireState<CounterRateState>(this)
    }

    override fun restoreState(state: StatState) {
        val restored = state.requireState<CounterRateState>(this)
        lock.guarded {
            totalDelta.store(restored.totalDelta)
            startTimestampNanos.store(restored.startTimestampNanos ?: Long.MAX_VALUE)
            lastCounter.store(restored.lastCounter ?: Double.NaN)
            lastTimestampNanos.store(restored.lastTimestampNanos)
        }
    }

    override fun reset() = lock.guarded {
        totalDelta.store(0.0)
        lastCounter.store(Double.NaN)
        lastTimestampNanos.store(Long.MIN_VALUE)
        startTimestampNanos.store(Long.MAX_VALUE)
    }
}
