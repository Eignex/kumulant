package com.eignex.kumulant.stat.regression

import com.eignex.util.linalg.DenseMatrix
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.SparseVector
import com.eignex.util.linalg.Vector
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class SoftmaxRegressionResultTest {

    @Test
    fun `sparse logits skip zero features with nonfinite coefficients`() {
        val r = result(
            arrayOf(doubleArrayOf(2.0, Double.NaN), doubleArrayOf(-1.0, Double.POSITIVE_INFINITY)),
            doubleArrayOf(0.5, -0.25),
        )
        for (x in listOf<Vector>(
            SparseVector.of(2, intArrayOf(0), doubleArrayOf(3.0)),
            SparseVector.of(2, intArrayOf(0, 1), doubleArrayOf(3.0, 0.0)),
            StridedVector(doubleArrayOf(3.0, 9.0, 0.0, 9.0)),
        )) {
            val logits = DoubleArray(2)

            r.logitsInto(x, logits)

            assertEquals(6.5, logits[0], 1e-12)
            assertEquals(-3.25, logits[1], 1e-12)
        }
    }

    private class StridedVector(private val backing: DoubleArray) : Vector {
        override val size: Int get() = backing.size / 2
        override fun get(index: Int): Double = backing[index * 2]
        override fun set(index: Int, value: Double) {
            backing[index * 2] = value
        }
        override fun toDoubleArray(): DoubleArray = DoubleArray(size) { this[it] }
    }

    private fun result(weights: Array<DoubleArray>, biases: DoubleArray): SoftmaxRegressionResult =
        SoftmaxRegressionResult(
            featureSize = weights[0].size,
            numClasses = weights.size,
            weights = DenseMatrix.ofRows(weights),
            biases = DenseVector.of(biases),
            totalWeights = 0.0,
            step = 0L,
            crossEntropy = 0.0,
        )

    @Test
    fun `logit computes bias plus weight dot x for the requested class`() {
        val r = result(
            weights = arrayOf(doubleArrayOf(1.0, 2.0), doubleArrayOf(-1.0, 0.5)),
            biases = doubleArrayOf(0.5, -0.25),
        )
        val x = DenseVector.of(doubleArrayOf(3.0, 4.0))
        assertEquals(0.5 + 1.0 * 3.0 + 2.0 * 4.0, r.logit(x, 0), 1e-12)
        assertEquals(-0.25 + -1.0 * 3.0 + 0.5 * 4.0, r.logit(x, 1), 1e-12)
    }

    @Test
    fun `logit rejects wrong feature size`() {
        val r = result(arrayOf(doubleArrayOf(1.0, 2.0)), doubleArrayOf(0.0))
        assertFailsWith<IllegalArgumentException> {
            r.logit(DenseVector.of(doubleArrayOf(1.0)), 0)
        }
    }

    @Test
    fun `sparse and generic inputs preserve logits probabilities and predictions`() {
        val r = result(
            weights = arrayOf(doubleArrayOf(1.0, -2.0, 0.5, 3.0), doubleArrayOf(-1.0, 1.0, 2.0, -0.5)),
            biases = doubleArrayOf(0.25, -0.75),
        )
        val dense = DenseVector.of(doubleArrayOf(2.0, 0.0, -1.0, 0.0))
        val sparse = SparseVector.of(4, intArrayOf(0, 2), doubleArrayOf(2.0, -1.0))
        val strided = StridedVector(doubleArrayOf(2.0, 9.0, 0.0, 9.0, -1.0, 9.0, 0.0, 9.0))

        val expected = r.probabilities(dense)
        for (x in listOf<Vector>(sparse, strided)) {
            val actual = r.probabilities(x)
            assertEquals(expected[0], actual[0], 1e-12)
            assertEquals(expected[1], actual[1], 1e-12)
            assertEquals(1.0, actual.sum(), 1e-12)
            assertEquals(r.predict(dense), r.predict(x))
            assertEquals(r.logit(dense, 0), r.logit(x, 0), 1e-12)
        }
    }

    @Test
    fun `init rejects mismatched weight shape`() {
        assertFailsWith<IllegalArgumentException> {
            SoftmaxRegressionResult(
                featureSize = 3,
                numClasses = 2,
                weights = DenseMatrix.ofRows(arrayOf(doubleArrayOf(1.0, 2.0), doubleArrayOf(3.0, 4.0))),
                biases = DenseVector.of(doubleArrayOf(0.0, 0.0)),
                totalWeights = 0.0,
                step = 0L,
                crossEntropy = 0.0,
            )
        }
    }

    @Test
    fun `init rejects mismatched bias length`() {
        assertFailsWith<IllegalArgumentException> {
            SoftmaxRegressionResult(
                featureSize = 2,
                numClasses = 2,
                weights = DenseMatrix.ofRows(arrayOf(doubleArrayOf(1.0, 2.0), doubleArrayOf(3.0, 4.0))),
                biases = DenseVector.of(doubleArrayOf(0.0)),
                totalWeights = 0.0,
                step = 0L,
                crossEntropy = 0.0,
            )
        }
    }
}
