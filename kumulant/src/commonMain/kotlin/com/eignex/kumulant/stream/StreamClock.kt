package com.eignex.kumulant.stream

import com.eignex.util.time.epochNanos

// Util's process-wide clock keeps Kumulant's stamps on the same origin as its callers.
internal fun currentTimeNanos(): Long = epochNanos()

// Timestamps use nanoseconds; rates are reported per second.
internal const val NANOS_PER_SECOND: Double = 1_000_000_000.0
