package com.eignex.kumulant.stat.event

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.isNotPositiveWeight
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.stream.serializedLock
import com.eignex.util.concurrent.guarded
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
@SerialName("CrossingSliceState")
internal data class CrossingSliceState(
    val counts: CrossingResult,
    val firstSide: Boolean?,
    val donatedBaseline: Boolean?,
) : StatState

// A donor can supply a baseline only if no earlier active slice has one. Defer that
// decision until read time, when the set of expired slices is known.
internal class CrossingSlice(
    level: Double,
    override val concurrency: Concurrency,
) : SeriesStat<CrossingResult> {
    private val lock = concurrency.serializedLock()
    private val local = CrossingStat(level)
    private var firstSide: Boolean? = null
    private var donatedBaseline: Boolean? = null

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        if (weight.isNotPositiveWeight()) return
        lock.guarded {
            if (firstSide == null) firstSide = value >= local.level
            local.update(value, timestampNanos, weight)
        }
    }

    override fun validateMerge(values: CrossingResult) = local.validateMerge(values)

    override fun merge(values: CrossingResult, timestampNanos: Long) = lock.guarded {
        local.merge(values.copy(endedAtOrAboveLevel = null), timestampNanos)
        if (firstSide == null && donatedBaseline == null) donatedBaseline = values.endedAtOrAboveLevel
    }

    override fun read(timestampNanos: Long): CrossingResult =
        CrossingStat(local.level).apply { appendSlice(this@CrossingSlice.exportState()) }.read(timestampNanos)

    override fun create(concurrency: Concurrency?) = CrossingSlice(local.level, concurrency ?: this.concurrency)

    override fun reset() = lock.guarded {
        local.reset()
        firstSide = null
        donatedBaseline = null
    }

    override fun exportState() = lock.guarded { CrossingSliceState(local.read(0L), firstSide, donatedBaseline) }

    private fun unpack(state: StatState): CrossingSliceState = when (state) {
        // Legacy snapshots retained only the final side. Avoid inferring a join from pooled counts.
        is CrossingResult -> CrossingSliceState(state.copy(endedAtOrAboveLevel = null), null, state.endedAtOrAboveLevel)
        else -> state.requireState<CrossingSliceState>(this)
    }

    override fun validateState(state: StatState) = local.validateState(unpack(state).counts)

    override fun restoreState(state: StatState) {
        val restored = unpack(state)
        lock.guarded {
            local.restoreState(restored.counts)
            firstSide = restored.firstSide
            donatedBaseline = restored.donatedBaseline
        }
    }
}
