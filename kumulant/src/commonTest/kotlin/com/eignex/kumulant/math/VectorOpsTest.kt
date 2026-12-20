package com.eignex.kumulant.math

import com.eignex.kumulant.DELTA
import com.eignex.kumulant.feat
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.SparseVector
import com.eignex.util.linalg.Vector
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class VectorOpsTest {
    private val inputs = listOf(
        feat(3.0, 0.0, -4.0),
        DenseVector.wrap(doubleArrayOf(Double.NaN, 3.0, Double.NaN, 0.0, Double.NaN, -4.0), 1, 3, 2),
        SparseVector.of(3, intArrayOf(0, 2), doubleArrayOf(3.0, -4.0)),
        object : Vector by feat(3.0, 0.0, -4.0) {
            override fun toDoubleArray(): DoubleArray = error("unexpected materialisation")
        },
    )

    @Test
    fun `dot uses logical coordinates across storage layouts`() {
        for (x in inputs) {
            for (y in inputs) assertEquals(25.0, x dot y, DELTA)
            assertEquals(-6.0, x dot doubleArrayOf(2.0, 9.0, 3.0), DELTA)
        }
    }

    @Test
    fun `sparse dot uses only matching stored indices`() {
        val x = SparseVector.of(Int.MAX_VALUE, intArrayOf(0, 2, 5, 8), doubleArrayOf(Double.NaN, 3.0, 7.0, -1.0))
        val y = SparseVector.of(Int.MAX_VALUE, intArrayOf(1, 2, 4, 8), doubleArrayOf(5.0, 4.0, 6.0, 2.0))

        assertEquals(10.0, x dot y)
    }

    @Test
    fun `sparse dot multiplies explicit zeroes but skips absent coordinates`() {
        val absent = SparseVector.of(2, intArrayOf(1), doubleArrayOf(3.0))
        val explicit = SparseVector.of(2, intArrayOf(0, 1), doubleArrayOf(0.0, 3.0))
        val weights = feat(Double.POSITIVE_INFINITY, 2.0)

        assertEquals(6.0, absent dot weights)
        assertTrue((explicit dot weights).isNaN())
    }

    @Test
    fun `sum ignores padding and includes stored values`() {
        for (x in inputs) assertEquals(-1.0, x.sum(), DELTA)
    }

    @Test
    fun `norm uses logical values without materialising inputs`() {
        for (x in inputs) assertEquals(5.0, x.norm(), DELTA)
    }

    @Test
    fun `custom norm propagates NaN even alongside infinity`() {
        val x = object : Vector by feat(Double.POSITIVE_INFINITY, Double.NaN) {}

        assertTrue(x.norm().isNaN())
    }

    @Test
    fun `copy overwrites every coordinate in a reused buffer`() {
        val destination = DoubleArray(3)
        for (x in inputs) {
            destination.fill(Double.NaN)

            x.copyInto(destination)

            assertContentEquals(doubleArrayOf(3.0, 0.0, -4.0), destination)
        }
    }

    @Test
    fun `copy rejects mismatched sizes before writing`() {
        val destination = doubleArrayOf(1.0, 2.0)
        for (x in inputs) {
            assertFailsWith<IllegalArgumentException> { x.copyInto(destination) }
            assertContentEquals(doubleArrayOf(1.0, 2.0), destination)
        }
    }

    @Test
    fun `dot rejects mismatched sizes`() {
        for (x in inputs) {
            assertFailsWith<IllegalArgumentException> { x dot feat(1.0) }
            assertFailsWith<IllegalArgumentException> { x dot doubleArrayOf(1.0) }
        }
    }
}
