package com.eignex.kumulant.stream

import kotlin.time.Clock
import kotlin.time.TimeSource

// Anchoring a monotonic mark to the wall clock once gives stamps comparable across processes that never
// step backwards within one, and leaves the hot path free of shared mutable state.
private val epochStart = Clock.System.now()
private val monoStart = TimeSource.Monotonic.markNow()
private val epochStartNanos = epochStart.epochSeconds * 1_000_000_000L + epochStart.nanosecondsOfSecond

internal fun currentTimeNanos(): Long = epochStartNanos + monoStart.elapsedNow().inWholeNanoseconds

// Timestamps use nanoseconds; rates are reported per second.
internal const val NANOS_PER_SECOND: Double = 1_000_000_000.0
