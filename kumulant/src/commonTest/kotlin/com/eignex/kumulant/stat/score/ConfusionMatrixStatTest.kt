package com.eignex.kumulant.stat.score

import com.eignex.kumulant.DELTA
import kotlin.math.sqrt
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class ConfusionMatrixStatTest {

    @Test
    fun `mcc is independent of the weight scale`() {
        for (weight in listOf(1e-100, 1e100)) {
            val result = ConfusionMatrixResult(2, doubleArrayOf(weight, 0.0, 0.0, weight))

            assertEquals(1.0, result.mcc, DELTA, "weight=$weight")
        }
    }

    @Test
    fun `matrix reductions respect predicted rows and true columns`() {
        val result = ConfusionMatrixResult(3, DoubleArray(9) { it + 1.0 })

        assertEquals(15.0, result.correct, DELTA)
        for (c in 0 until 3) {
            assertEquals(6.0 + 9.0 * c, result.predictedTotal(c), DELTA)
            assertEquals(12.0 + 3.0 * c, result.actualTotal(c), DELTA)
        }
    }

    @Test
    fun `matrix reductions preserve negative cell weights`() {
        val result = ConfusionMatrixResult(2, doubleArrayOf(-2.0, 3.0, 4.0, 5.0))

        assertEquals(10.0, result.totalWeights)
        assertEquals(3.0, result.correct)
        assertEquals(1.0, result.predictedTotal(0))
        assertEquals(2.0, result.actualTotal(0))
    }

    @Test
    fun `mcc combines asymmetric multiclass margins`() {
        val result = ConfusionMatrixResult(3, DoubleArray(9) { it + 1.0 })
        val expected = -54.0 / sqrt(1188.0 * 1332.0)

        assertEquals(expected, result.mcc, DELTA)
    }

    @Test
    fun `counts pair into the predicted-by-truth cell`() {
        val s = ConfusionMatrixStat(numClasses = 3)
        s.update(0.0, 0.0)
        s.update(1.0, 1.0)
        s.update(2.0, 2.0)
        s.update(0.0, 1.0)
        s.update(2.0, 0.0)
        val r = s.read()
        assertEquals(1.0, r.count(0, 0), DELTA)
        assertEquals(1.0, r.count(0, 1), DELTA)
        assertEquals(1.0, r.count(1, 1), DELTA)
        assertEquals(1.0, r.count(2, 0), DELTA)
        assertEquals(1.0, r.count(2, 2), DELTA)
        assertEquals(5.0, r.totalWeights, DELTA)
        assertEquals(3.0, r.correct, DELTA)
        assertEquals(3.0 / 5.0, r.accuracy, DELTA)
    }

    @Test
    fun `out of range labels are dropped`() {
        val s = ConfusionMatrixStat(numClasses = 2)
        s.update(5.0, 0.0)
        s.update(0.0, -1.0)
        s.update(Double.NaN, 0.0)
        assertEquals(0.0, s.read().totalWeights, DELTA)
    }

    @Test
    fun `per class precision recall and F1 match formula on a 2-by-2 case`() {
        val s = ConfusionMatrixStat(numClasses = 2)
        repeat(4) { s.update(1.0, 1.0) }
        repeat(2) { s.update(0.0, 1.0) }
        repeat(1) { s.update(1.0, 0.0) }
        repeat(3) { s.update(0.0, 0.0) }
        val r = s.read()
        assertEquals(4.0 / 5.0, r.precision(1), DELTA)
        assertEquals(4.0 / 6.0, r.recall(1), DELTA)
        val expectedF1 = 2.0 * (4.0 / 5.0) * (4.0 / 6.0) / (4.0 / 5.0 + 4.0 / 6.0)
        assertEquals(expectedF1, r.f1(1), DELTA)
        assertEquals(3.0 / 5.0, r.precision(0), DELTA)
        assertEquals(3.0 / 4.0, r.recall(0), DELTA)
        assertEquals((r.f1(0) + r.f1(1)) / 2.0, r.macroF1, DELTA)
        assertEquals(0.7, r.accuracy, DELTA)
    }

    @Test
    fun `mcc reproduces the binary closed form`() {
        val s = ConfusionMatrixStat(numClasses = 2)
        repeat(4) { s.update(1.0, 1.0) }
        repeat(2) { s.update(0.0, 1.0) }
        repeat(1) { s.update(1.0, 0.0) }
        repeat(3) { s.update(0.0, 0.0) }
        val tp = 4.0
        val tn = 3.0
        val fp = 1.0
        val fn = 2.0
        val expected = (tp * tn - fp * fn) /
            sqrt((tp + fp) * (tp + fn) * (tn + fp) * (tn + fn))
        assertEquals(expected, s.read().mcc, DELTA)
    }

    @Test
    fun `empty stream produces well defined zero accuracy and macro F1`() {
        val r = ConfusionMatrixStat(numClasses = 4).read()
        assertEquals(0.0, r.accuracy, DELTA)
        assertEquals(0.0, r.macroF1, DELTA)
        assertEquals(0.0, r.mcc, DELTA)
    }

    @Test
    fun `merge sums cell weights`() {
        val a = ConfusionMatrixStat(3).apply {
            update(0.0, 0.0)
            update(1.0, 2.0)
        }
        val b = ConfusionMatrixStat(3).apply {
            update(0.0, 0.0)
            update(2.0, 1.0)
        }
        a.merge(b.read())
        val r = a.read()
        assertEquals(2.0, r.count(0, 0), DELTA)
        assertEquals(1.0, r.count(1, 2), DELTA)
        assertEquals(1.0, r.count(2, 1), DELTA)
    }

    @Test
    fun `reset zeroes all cells`() {
        val s = ConfusionMatrixStat(2).apply {
            update(0.0, 1.0)
            update(1.0, 0.0)
        }
        s.reset()
        assertEquals(0.0, s.read().totalWeights, DELTA)
    }

    @Test
    fun `a class count whose square overflows Int is rejected`() {
        assertFailsWith<IllegalArgumentException> { ConfusionMatrixStat(numClasses = 65_536) }
    }
}
