package com.eignex.kumulant.operation

import com.eignex.kumulant.core.StatState
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** State of a throttled or sampled stat: the throttle's position in its cycle and the inner state. */
@Serializable
@SerialName("GateState")
internal data class GateState(
    /** Updates since the last forwarded one; always 0 for sampling, whose draws are not state. */
    val phase: Long,
    val inner: StatState,
) : StatState

/** State of a hysteresis wrapper: its latch, null before the first update, and the inner state. */
@Serializable
@SerialName("HysteresisState")
internal data class HysteresisState(val high: Boolean?, val inner: StatState) : StatState

/** State of a self-lagged stat: the last values still to be paired, oldest first, and the inner state. */
@Serializable
@SerialName("LagState")
internal data class LagState(val history: List<Double>, val inner: StatState) : StatState

/** State of a derivative wrapper: the reference sample, null before the first update, and the inner state. */
@Serializable
@SerialName("DerivativeState")
internal data class DerivativeState(val reference: TimedValue?, val inner: StatState) : StatState

/** A value and its epoch timestamp. */
@Serializable
internal data class TimedValue(val value: Double, val timestampNanos: Long)

/** State of a time resampler: the open bucket, null before the first update, and the inner state. */
@Serializable
@SerialName("ResampleState")
internal data class ResampleState(val open: OpenBucket?, val inner: StatState) : StatState

/** A resampling bucket that has not been flushed yet. */
@Serializable
internal data class OpenBucket(
    /** Bucket index, the epoch timestamp divided by the bucket length. */
    val index: Long,
    val weight: Double,
    val sum: Double,
    val last: Double,
    val min: Double,
    val max: Double,
    /** Epoch timestamp of [last]. */
    val endTimestampNanos: Long,
)
