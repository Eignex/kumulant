package com.eignex.kumulant.stat.event

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.stream.runConcurrently
import kotlin.test.Test
import kotlin.test.assertEquals

class RunLengthStatTest {

    @Test
    fun `concurrent merges and updates preserve an unbroken run`() {
        for (mode in listOf(Concurrency.Relaxed, Concurrency.Strict, Concurrency.HighWrite)) {
            val stat = RunLengthStat(mode)
            val one = RunLengthResult(1L, 1L)

            runConcurrently(4, 1000) { writer, _ ->
                if (writer == 0) stat.update(1.0) else stat.merge(one)
            }

            assertEquals(RunLengthResult(4000L, 4000L), stat.read(), "mode=$mode")
        }
    }

    @Test
    fun `tracks current and longest run`() {
        val s = RunLengthStat()
        listOf(1.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0, 1.0).forEach { s.update(it) }
        val r = s.read()
        assertEquals(1L, r.current)
        assertEquals(3L, r.longest)
    }

    @Test
    fun `zero resets the current run`() {
        val s = RunLengthStat()
        listOf(1.0, 1.0, 0.0, 1.0).forEach { s.update(it) }
        val r = s.read()
        assertEquals(1L, r.current)
        assertEquals(2L, r.longest)
    }

    @Test
    fun `NaN counts as falsy and resets the current run`() {
        val s = RunLengthStat()
        listOf(1.0, 1.0, Double.NaN, 1.0).forEach { s.update(it) }
        val r = s.read()
        assertEquals(1L, r.current)
        assertEquals(2L, r.longest)
    }

    @Test
    fun `negative non-zero values are truthy`() {
        val s = RunLengthStat()
        listOf(-1.0, -2.0, -3.0).forEach { s.update(it) }
        val r = s.read()
        assertEquals(3L, r.current)
        assertEquals(3L, r.longest)
    }

    @Test
    fun `read on a fresh stat returns zeros`() {
        val r = RunLengthStat().read()
        assertEquals(0L, r.current)
        assertEquals(0L, r.longest)
    }
}
