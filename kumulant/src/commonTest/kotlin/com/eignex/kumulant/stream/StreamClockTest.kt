package com.eignex.kumulant.stream

import kotlin.test.Test
import kotlin.test.assertTrue
import kotlin.time.Clock
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

class StreamClockTest {

    @Test
    fun `currentTimeNanos never decreases across successive calls`() {
        val samples = LongArray(1_000) { currentTimeNanos() }
        for (i in 1 until samples.size) {
            assertTrue(
                samples[i] >= samples[i - 1],
                "sample[$i]=${samples[i]} < sample[${i - 1}]=${samples[i - 1]}",
            )
        }
    }

    @Test
    fun `currentTimeNanos counts nanoseconds since the Unix epoch`() {
        val before = Clock.System.now()
        val stamp = Instant.fromEpochSeconds(0L, currentTimeNanos())
        val after = Clock.System.now()

        assertTrue(stamp in (before - 1.seconds)..(after + 1.seconds), "$stamp outside [$before, $after]")
    }
}
