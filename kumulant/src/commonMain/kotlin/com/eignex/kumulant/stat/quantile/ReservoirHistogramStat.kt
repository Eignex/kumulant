package com.eignex.kumulant.stat.quantile

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.HasObservationCount
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.preview
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.math.splitmix64
import com.eignex.kumulant.stat.StatDefaults
import com.eignex.kumulant.stream.monotonicMode
import com.eignex.kumulant.stream.welfordLock
import com.eignex.util.arrays.emptyDoubleArray
import com.eignex.util.collections.IndexedMaxHeap
import com.eignex.util.collections.MutableLongIntMap
import com.eignex.util.concurrent.guarded
import com.eignex.util.random.deriveChildSeed
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.math.exp
import kotlin.math.ln
import kotlin.random.Random

/**
 * Reservoir sampling snapshot.
 *
 * [values] holds the retained sample (size up to `capacity`); [keys] holds the
 * parallel A-Res priority keys used to drive merging. [totalSeen] and
 * [totalWeight] count every observed update, not just retained ones.
 */
@Serializable
@SerialName("ReservoirResult")
data class ReservoirResult(
    /** Retained sample values; length up to [capacity]. */
    val values: DoubleArray,
    /** Ordered A-Res priorities for merging. Extreme weights can produce keys outside the unit interval. */
    val keys: DoubleArray,
    /** Reservoir size. */
    val capacity: Int,
    /** Total observations the sketch has absorbed (not just retained). */
    val totalSeen: Long,
    /** Cumulative observation weight folded in. */
    val totalWeight: Double,
) : HasObservationCount,
    StatState {

    override val totalWeights: Double get() = totalWeight
    override fun equals(other: Any?): Boolean = other is ReservoirResult &&
        values.contentEquals(other.values) &&
        keys.contentEquals(other.keys) &&
        capacity == other.capacity &&
        totalSeen == other.totalSeen &&
        totalWeight == other.totalWeight

    override fun hashCode(): Int {
        var h = values.contentHashCode()
        h = 31 * h + keys.contentHashCode()
        h = 31 * h + capacity.hashCode()
        h = 31 * h + totalSeen.hashCode()
        h = 31 * h + totalWeight.hashCode()
        return h
    }

    override fun toString(): String = "ReservoirResult(" +
        "values=${values.preview()}, " +
        "keys=${keys.preview()}, " +
        "capacity=$capacity, " +
        "totalSeen=$totalSeen, " +
        "totalWeight=$totalWeight)"
}

/**
 * Linear-interpolated quantile at [probability] from the reservoir sample. Each retained value
 * counts once: A-Res admission already favours heavier observations, so the sample stands for
 * the weighted stream and reweighting it would count the weights twice.
 */
fun ReservoirResult.quantile(probability: Double): Double {
    require(probability in 0.0..1.0) { "Probability must be between 0.0 and 1.0" }
    if (values.isEmpty()) return Double.NaN
    val sorted = values.copyOf().also { it.sort() }
    if (sorted.size == 1) return sorted[0]
    val rank = probability * (sorted.size - 1)
    val lo = rank.toInt()
    val hi = (lo + 1).coerceAtMost(sorted.size - 1)
    val frac = rank - lo
    val lower = sorted[lo]
    val upper = sorted[hi]
    if (frac == 0.0 || lower == upper) return lower
    val span = upper - lower
    return if (span.isFinite()) lower + frac * span else (1.0 - frac) * lower + frac * upper
}

private fun nextUp(d: Double): Double {
    if (d.isNaN() || d == Double.POSITIVE_INFINITY) return d
    if (d == 0.0) return Double.MIN_VALUE
    val bits = d.toRawBits()
    return Double.fromBits(if (d > 0.0) bits + 1 else bits - 1)
}

/** Bucket the retained sample into [binCount] equal-width bins between min and max. */
fun ReservoirResult.toSparseHistogram(binCount: Int): SparseHistogramResult {
    require(binCount > 0) { "binCount must be > 0" }
    if (values.isEmpty()) {
        return SparseHistogramResult(emptyDoubleArray(), emptyDoubleArray(), emptyDoubleArray())
    }
    var lo = values[0]
    var hi = values[0]
    for (v in values) {
        if (v < lo) lo = v
        if (v > hi) hi = v
    }
    if (lo == hi) {
        // Preserve the [lower, upper) contract by widening the single-point bucket
        // by one ULP. Empty intervals would be unbucketed by consumers.
        return SparseHistogramResult(
            doubleArrayOf(lo),
            doubleArrayOf(nextUp(lo)),
            doubleArrayOf(values.size.toDouble()),
        )
    }
    val width = (hi - lo) / binCount
    val counts = DoubleArray(binCount)
    for (v in values) {
        val idx = ((v - lo) / width).toInt().coerceIn(0, binCount - 1)
        counts[idx] += 1.0
    }
    var populated = 0
    for (c in counts) if (c > 0.0) populated++
    val lowers = DoubleArray(populated)
    val uppers = DoubleArray(populated)
    val weights = DoubleArray(populated)
    var cursor = 0
    for (i in 0 until binCount) {
        if (counts[i] > 0.0) {
            lowers[cursor] = lo + i * width
            uppers[cursor] = if (i == binCount - 1) nextUp(hi) else lo + (i + 1) * width
            weights[cursor] = counts[i]
            cursor++
        }
    }
    return SparseHistogramResult(lowers, uppers, weights)
}

/**
 * Weighted reservoir sample of size [capacity] via Algorithm A-Res
 * (Efraimidis & Spirakis). The top `k` priorities by `u^(1/w)` are retained.
 * Priorities near zero or one use `ln(w) - ln(-ln(u))` to preserve their ordering
 * below or above the ordinary keys. Snapshots retain the keys and observation count, so
 * restoring with the same seed continues the sequence of draws.
 *
 * **Use cases:** keeping a representative sample of a stream you intend to
 * post-process; model training over a uniform/weighted subsample, ad-hoc
 * percentile lookups via the sample distribution, scratch-pad for
 * downstream analytics that need raw values rather than aggregates.
 *
 * **Memory:** O([capacity]) key/value slots and, outside relaxed mode, a priority index.
 *
 * **Update:** O(1) to reject a key and O(log [capacity]) to replace one with the priority index.
 * Equal minimum priorities or a merged NaN priority require O([capacity]) scans to preserve slot
 * selection. Relaxed mode scans per CAS attempt and can retry under contention.
 *
 * **Concurrency:** [Concurrency.Strict] and [Concurrency.HighWrite] use an outer
 * lock across updates, merges, reads, and resets. [Concurrency.Relaxed] uses CAS
 * admission of each key/value pair and an atomic draw counter. Reads are not an atomic
 * snapshot across slots, and no sampling-error bound is guaranteed under contention.
 * [Concurrency.None] runs without synchronisation.
 */
class ReservoirHistogramStat(
    /** Reservoir size (capacity of retained samples). */
    val capacity: Int = StatDefaults.RESERVOIR_HISTOGRAM_CAPACITY,
    /** PRNG seed for reproducible reservoir admission. */
    val seed: Long = Random.Default.nextLong(),
    override val concurrency: Concurrency = Concurrency.None,
) : SeriesStat<ReservoirResult> {

    init {
        require(capacity > 0) { "capacity must be > 0" }
    }

    private val mode = concurrency.monotonicMode()

    private val outerLock = concurrency.welfordLock()

    // Mixing before adding the draw index keeps adjacent seeds on distinct streams.
    private val streamSeed = splitmix64(seed)

    // Copies made by `create`, so each gets its own admission stream. See `create`.
    private val copies = mode.newLong(0L)

    // Key and value live in one immutable slot swapped by a single CAS. Separate key and value cells
    // let a delayed value store from one admission overwrite the value of a later admission that
    // already replaced its key, permanently pairing a key with the wrong value.
    private class Slot(val key: Double, val value: Double)

    // Every generated priority is finite and beats the empty slot.
    private val emptySlot = Slot(Double.NEGATIVE_INFINITY, 0.0)

    private val slots = Array(capacity) { mode.newReference(emptySlot) }
    private val priorityIndex = if (concurrency == Concurrency.Relaxed) null else ReservoirPriorityIndex(capacity)
    private val totalSeenCell = mode.newLong(0L)
    private val totalWeightCell = mode.newDouble(0.0)

    private fun drawKey(weight: Double): Double {
        // Midpoints of 52-bit intervals keep both logarithms finite, even at the endpoints.
        val bits = splitmix64(streamSeed + totalSeenCell.addAndGet(1L)) ushr 12
        val u = (bits.toDouble() + 0.5) / (1L shl 52).toDouble()
        if (weight == 1.0 && u in ORDINARY_KEYS) return u
        val arrival = -ln(u)
        val key = exp(-arrival / weight)
        return if (key in ORDINARY_KEYS) key else ln(weight) - ln(arrival)
    }

    private fun admit(value: Double, key: Double) {
        val index = priorityIndex
        if (index != null && index.accepts(key)) {
            admitIndexed(value, key, index)
        } else {
            admitByScan(value, key)
        }
    }

    private fun admitIndexed(value: Double, key: Double, index: ReservoirPriorityIndex) {
        var minIdx = index.minimumSlot()
        val minKey = slots[minIdx].load().key
        if (key <= minKey) return
        // The heap orders priorities only; ties retain the scan's lowest-slot choice.
        if (index.hasTies(minKey)) {
            for (i in 0 until minIdx) {
                if (slots[i].load().key == minKey) {
                    minIdx = i
                    break
                }
            }
        }
        slots[minIdx].store(Slot(key, value))
        index.replace(minIdx, minKey, key)
    }

    private fun admitByScan(value: Double, key: Double) {
        // Scan for the min-key slot; CAS-replace. Retry on lost CAS.
        var admitted: Slot? = null
        while (true) {
            var minIdx = 0
            var minSlot = slots[0].load()
            for (i in 1 until capacity) {
                val slot = slots[i].load()
                if (slot.key < minSlot.key) {
                    minSlot = slot
                    minIdx = i
                }
            }
            if (key <= minSlot.key) return // not admit-worthy
            val next = admitted ?: Slot(key, value).also { admitted = it }
            if (slots[minIdx].compareAndSet(minSlot, next)) return
            // Lost the CAS; re-scan against the updated state.
        }
    }

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isNotPositiveWeight()) return
        outerLock.guarded {
            val key = drawKey(weight)
            admit(value, key)
            totalWeightCell.add(weight)
        }
    }

    /**
     * Derives the copy's seed rather than passing this stat's own.
     *
     * A windowed reservoir builds one of these per slice, and slices sharing a seed would draw the
     * same admission keys in the same order - so whether an observation survived would turn on its
     * position within its slice rather than on its weight. The trees and forests derive for the same
     * reason; advancing a counter here is what makes each copy distinct.
     */
    override fun create(concurrency: Concurrency?) = ReservoirHistogramStat(
        capacity,
        deriveChildSeed(seed, copies.addAndGet(1L)),
        concurrency ?: this.concurrency,
    )

    override fun validateMerge(values: ReservoirResult) {
        require(values.values.size == values.keys.size) {
            "ReservoirResult values/keys size mismatch"
        }
    }

    override fun merge(values: ReservoirResult, timestampNanos: Long) {
        validateMerge(values)
        outerLock.guarded {
            for (i in values.values.indices) {
                admit(values.values[i], snapshotPriority(values.keys[i]))
            }
            totalSeenCell.add(values.totalSeen)
            totalWeightCell.add(values.totalWeight)
        }
    }

    override fun reset() {
        outerLock.guarded {
            for (slot in slots) slot.store(emptySlot)
            priorityIndex?.reset()
            totalSeenCell.store(0L)
            totalWeightCell.store(0.0)
        }
    }

    override fun exportState(): ReservoirResult = read()

    override fun validateState(state: StatState) {
        val restored = state.requireState<ReservoirResult>(this)
        validateMerge(restored)
        require(restored.capacity == capacity && restored.values.size <= capacity) {
            "ReservoirHistogramStat state for capacity ${restored.capacity} does not fit capacity $capacity"
        }
    }

    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as ReservoirResult
        outerLock.guarded {
            for (slot in slots) slot.store(emptySlot)
            priorityIndex?.reset()
            for (i in restored.values.indices) admit(restored.values[i], snapshotPriority(restored.keys[i]))
            totalSeenCell.store(restored.totalSeen)
            totalWeightCell.store(restored.totalWeight)
        }
    }

    override fun read(timestampNanos: Long): ReservoirResult = outerLock.guarded {
        // Snapshot under outerLock (strict) or best-effort (relaxed). Filter
        // out unfilled slots by sentinel key.
        val outVals = DoubleArray(capacity)
        val outKeys = DoubleArray(capacity)
        var cursor = 0
        for (cell in slots) {
            val slot = cell.load()
            if (slot !== emptySlot) {
                outKeys[cursor] = slot.key
                outVals[cursor] = slot.value
                cursor++
            }
        }
        ReservoirResult(
            values = outVals.copyOf(cursor),
            keys = outKeys.copyOf(cursor),
            capacity = capacity,
            totalSeen = totalSeenCell.load(),
            totalWeight = totalWeightCell.load(),
        )
    }
}

// Keep the ordinary scale away from subnormals and leave about half the significand
// for distinguishing distances from one. The log priorities in both tails lie outside [0, 1].
private val ORDINARY_KEYS = 1e-300..0.99999999

// Raw A-Res snapshots can also carry tail keys. At a rounded endpoint only the
// rounding boundary is recoverable (half the gap to the nearest distinct Double).
private fun snapshotPriority(key: Double): Double = when {
    key in ORDINARY_KEYS || key !in 0.0..1.0 -> key
    key == 0.0 -> -ln(-ln(Double.MIN_VALUE) + ln(2.0))
    key == 1.0 -> 54.0 * ln(2.0)
    else -> -ln(-ln(key))
}

private class ReservoirPriorityIndex(capacity: Int) {
    private val heap = IndexedMaxHeap(capacity).apply {
        for (i in 0 until capacity) insert(i, Double.POSITIVE_INFINITY)
    }
    private val counts = MutableLongIntMap(capacity).apply {
        put(Double.NEGATIVE_INFINITY.toRawBits(), capacity)
    }
    private var usable = true

    fun accepts(key: Double): Boolean {
        // NaN comparisons in scan admission depend on slot order, which a heap cannot represent.
        usable = usable && !key.isNaN()
        return usable
    }

    fun minimumSlot(): Int {
        val empty = counts.getOrDefault(Double.NEGATIVE_INFINITY.toRawBits(), 0)
        return if (empty > 0) heap.capacity - empty else heap.peekMax()
    }

    fun hasTies(key: Double): Boolean = key != Double.NEGATIVE_INFINITY && counts.getOrDefault(priorityBits(key), 0) > 1

    fun replace(slot: Int, previous: Double, next: Double) {
        val previousBits = priorityBits(previous)
        if (counts.addTo(previousBits, -1) == 0) counts.remove(previousBits)
        counts.addTo(priorityBits(next), 1)
        heap.updateKey(slot, -next)
    }

    fun reset() {
        heap.resetAllKeysInIdOrder(Double.POSITIVE_INFINITY)
        counts.clear()
        counts.put(Double.NEGATIVE_INFINITY.toRawBits(), heap.capacity)
        usable = true
    }

    // Signed zeros compare equal during minimum selection.
    private fun priorityBits(key: Double): Long = if (key == 0.0) 0L else key.toRawBits()
}
