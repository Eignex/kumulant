package com.eignex.kumulant.stat.regression

import com.eignex.kumulant.schema.optimizer.Adam
import com.eignex.kumulant.schema.optimizer.Sgd
import com.eignex.kumulant.stat.regression.glm.ConstantRate
import com.eignex.kumulant.stat.regression.glm.StepDecay
import com.eignex.util.linalg.DenseMatrix
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.SparseVector
import com.eignex.util.linalg.Vector
import kotlin.math.abs
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class SoftmaxRegressionStatTest {
    @Test
    fun `Adam applies momentum at implicit zero features`() {
        val dense = SoftmaxRegressionStat(2, 3, Adam())
        val sparse = dense.create()
        for (stat in listOf(dense, sparse)) stat.update(doubleArrayOf(1.0, 0.0), 1.0)

        dense.update(doubleArrayOf(0.0, 1.0), 2.0)
        sparse.update(SparseVector.of(2, intArrayOf(1), doubleArrayOf(1.0)), 2.0)

        assertTrue(dense.read().weights.values.contentEquals(sparse.read().weights.values))
    }

    @Test
    fun `editing snapshot parameters does not change the model`() {
        val stat = SoftmaxRegressionStat(featureSize = 2, numClasses = 3)
        stat.update(DenseVector.of(doubleArrayOf(2.0, -3.0)), 1.0)
        val expected = stat.read()
        val edited = stat.read()

        edited.weights[1, 0] = 100.0
        edited.biases[1] = 100.0

        val actual = stat.read()
        assertTrue(expected.weights.values.contentEquals(actual.weights.values))
        assertTrue(expected.biases.toDoubleArray().contentEquals(actual.biases.toDoubleArray()))
    }

    @Test
    fun `rectangular snapshots preserve coefficients for every class and feature`() {
        val stat = SoftmaxRegressionStat(featureSize = 2, numClasses = 3, optimizer = Sgd(ConstantRate(0.3)))

        stat.update(doubleArrayOf(2.0, -3.0), 1.0)
        val result = stat.read()

        for (c in 0 until 3) {
            val bias = if (c == 1) 0.2 else -0.1
            assertEquals(bias, result.biases[c], 1e-12)
            assertEquals(2.0 * bias, result.weights[c, 0], 1e-12)
            assertEquals(-3.0 * bias, result.weights[c, 1], 1e-12)
        }
    }

    @Test
    fun `snapshots remain independent of subsequent updates and reset`() {
        val stat = SoftmaxRegressionStat(featureSize = 2, numClasses = 3)
        stat.update(doubleArrayOf(2.0, -3.0), 1.0)
        val snapshot = stat.read()
        val weights = snapshot.weights.values.copyOf()
        val biases = snapshot.biases.values.copyOf()

        stat.update(doubleArrayOf(-1.0, 4.0), 2.0)
        stat.reset()

        assertTrue(snapshot.weights.values.contentEquals(weights))
        assertTrue(snapshot.biases.values.contentEquals(biases))
    }

    private class CustomVector(private val values: DoubleArray) : Vector {
        override val size: Int get() = values.size
        override fun get(index: Int): Double = values[index]
        override fun set(index: Int, value: Double) {
            values[index] = value
        }
        override fun toDoubleArray(): DoubleArray = values.copyOf()
    }

    @Test
    fun `softmax probabilities sum to one and predict matches argmax`() {
        val r = SoftmaxRegressionResult(
            featureSize = 2,
            numClasses = 3,
            weights = DenseMatrix.ofRows(
                arrayOf(
                    doubleArrayOf(1.0, 0.0),
                    doubleArrayOf(0.0, 1.0),
                    doubleArrayOf(-1.0, -1.0),
                ),
            ),
            biases = DenseVector.of(doubleArrayOf(0.0, 0.0, 0.0)),
            totalWeights = 0.0,
            step = 0L,
            crossEntropy = 0.0,
        )
        val p = r.probabilities(DenseVector.of(doubleArrayOf(2.0, 1.0)))
        val total = p.sum()
        assertEquals(1.0, total, 1e-9)
        assertEquals(0, r.predict(DenseVector.of(doubleArrayOf(2.0, 1.0))))
    }

    @Test
    fun `destination scoring matches allocating scoring and validates before mutation`() {
        val result = SoftmaxRegressionResult(
            featureSize = 2,
            numClasses = 3,
            weights = DenseMatrix.ofRows(
                arrayOf(doubleArrayOf(1.0, 0.0), doubleArrayOf(0.0, 1.0), doubleArrayOf(-1.0, 1.0)),
            ),
            biases = DenseVector.of(doubleArrayOf(0.2, -0.1, 0.4)),
            totalWeights = 0.0,
            step = 0L,
            crossEntropy = 0.0,
        )
        val x = DenseVector.of(doubleArrayOf(2.0, -1.0))
        val probabilities = DoubleArray(3)

        result.probabilitiesInto(x, probabilities)

        assertTrue(probabilities.contentEquals(result.probabilities(x)))
        assertEquals(result.predict(x), result.predict(x))
        val untouched = doubleArrayOf(7.0, 8.0)
        assertFailsWith<IllegalArgumentException> { result.probabilitiesInto(x, untouched) }
        assertTrue(untouched.contentEquals(doubleArrayOf(7.0, 8.0)))
    }

    @Test
    fun `single class logits respect matrix views and reversed feature strides`() {
        val weights = DenseMatrix.zero(5, 4).view(1, 1, 3, 2)
        weights[1, 0] = 2.0
        weights[1, 1] = -3.0
        val result = SoftmaxRegressionResult(
            2, 3, weights, DenseVector.of(doubleArrayOf(0.0, 0.5, 0.0)), 0.0, 0L, 0.0,
        )
        val features = DenseVector.wrap(doubleArrayOf(4.0, 99.0, 5.0), 2, 2, -2)

        assertEquals(-1.5, result.logit(features, 1))
    }

    @Test
    fun `destination scoring accepts dense sparse strided and custom vectors`() {
        val result = SoftmaxRegressionResult(
            featureSize = 2,
            numClasses = 3,
            weights = DenseMatrix.ofRows(
                arrayOf(doubleArrayOf(1.0, -1.0), doubleArrayOf(2.0, 0.5), doubleArrayOf(-0.5, 1.5)),
            ),
            biases = DenseVector.of(doubleArrayOf(0.1, 0.2, -0.3)),
            totalWeights = 0.0,
            step = 0L,
            crossEntropy = 0.0,
        )
        val dense = DenseVector.of(doubleArrayOf(0.25, -0.5))
        val sparse = SparseVector.of(2, intArrayOf(0, 1), doubleArrayOf(0.25, -0.5))
        val strided = DenseVector.wrap(doubleArrayOf(0.25, 9.0, -0.5, 9.0), 0, 2, 2)
        val custom = CustomVector(doubleArrayOf(0.25, -0.5))
        val expected = result.probabilities(dense)

        for (x in listOf<Vector>(sparse, strided, custom)) {
            val actual = DoubleArray(3)
            result.probabilitiesInto(x, actual)
            assertTrue(actual.contentEquals(expected))
            assertEquals(result.predict(dense), result.predict(x))
        }
    }

    @Test
    fun `learns a separable three-class problem`() {
        for (optimizer in listOf(Sgd(ConstantRate(0.2)), Adam(ConstantRate(0.05)))) {
            val stat = SoftmaxRegressionStat(featureSize = 2, numClasses = 3, optimizer = optimizer)
            val rng = Random(123L)
            val centers = arrayOf(
                doubleArrayOf(2.0, 0.0),
                doubleArrayOf(-2.0, 2.0),
                doubleArrayOf(-2.0, -2.0),
            )
            repeat(3000) {
                val c = rng.nextInt(3)
                val x = doubleArrayOf(
                    centers[c][0] + rng.nextDouble() * 0.4 - 0.2,
                    centers[c][1] + rng.nextDouble() * 0.4 - 0.2,
                )
                stat.update(x, c.toDouble(), 1.0)
            }
            val r = stat.read()
            var correct = 0
            val n = 600
            repeat(n) {
                val c = rng.nextInt(3)
                val x = DenseVector.of(
                    doubleArrayOf(
                        centers[c][0] + rng.nextDouble() * 0.4 - 0.2,
                        centers[c][1] + rng.nextDouble() * 0.4 - 0.2,
                    ),
                )
                if (r.predict(x) == c) correct++
            }
            assertTrue(correct.toDouble() / n > 0.95, "$optimizer accuracy=${correct.toDouble() / n}")
        }
    }

    @Test
    fun `update tracks total weights and step count`() {
        val stat = SoftmaxRegressionStat(featureSize = 2, numClasses = 2)
        stat.update(doubleArrayOf(0.1, 0.2), 1.0, weight = 1.0)
        stat.update(doubleArrayOf(0.3, 0.4), 0.0, weight = 2.0)
        val r = stat.read()
        assertEquals(3.0, r.totalWeights, 1e-9)
        assertEquals(2L, r.step)
    }

    @Test
    fun `out of range class labels are ignored`() {
        val stat = SoftmaxRegressionStat(featureSize = 1, numClasses = 2)
        stat.update(doubleArrayOf(1.0), 5.0, weight = 1.0)
        stat.update(doubleArrayOf(1.0), -1.0, weight = 1.0)
        assertEquals(0.0, stat.read().totalWeights, 1e-9)
    }

    @Test
    fun `reset clears parameters and counters`() {
        val stat = SoftmaxRegressionStat(featureSize = 2, numClasses = 3)
        repeat(50) { stat.update(doubleArrayOf(it.toDouble(), 1.0), (it % 3).toDouble()) }
        stat.reset()
        val r = stat.read()
        for (k in 0 until 3) for (i in 0 until 2) assertEquals(0.0, r.weights[k, i], 1e-12)
        for (k in 0 until 3) assertEquals(0.0, r.biases[k], 1e-12)
        assertEquals(0.0, r.totalWeights, 1e-12)
        assertEquals(0L, r.step)
    }

    @Test
    fun `merge blends weights sample-weighted`() {
        val a = SoftmaxRegressionStat(featureSize = 2, numClasses = 2, optimizer = Sgd(ConstantRate(0.1)))
        val b = SoftmaxRegressionStat(featureSize = 2, numClasses = 2, optimizer = Sgd(ConstantRate(0.1)))
        repeat(100) { a.update(doubleArrayOf(1.0, 0.0), 1.0) }
        repeat(100) { b.update(doubleArrayOf(0.0, 1.0), 0.0) }
        a.merge(b.read())
        val r = a.read()
        assertEquals(200.0, r.totalWeights, 1e-9)
        assertTrue(abs(r.crossEntropy) > 0.0)
    }

    @Test
    fun `a stat merged into a fresh one resumes the learning rate schedule`() {
        val optimizer = Sgd(StepDecay(eta = 1.0, k = 1.0))
        val trained = SoftmaxRegressionStat(featureSize = 1, numClasses = 2, optimizer = optimizer)
        val rng = Random(3)
        repeat(500) {
            val x = rng.nextDouble()
            trained.update(DenseVector.of(doubleArrayOf(x)), if (x > 0.5) 1.0 else 0.0)
        }
        val merged = SoftmaxRegressionStat(featureSize = 1, numClasses = 2, optimizer = optimizer)
        merged.merge(trained.read())
        val x = DenseVector.of(doubleArrayOf(0.9))
        trained.update(x, 0.0)
        merged.update(x, 0.0)
        assertEquals(trained.read().weights[0, 0], merged.read().weights[0, 0], 1e-12)
    }
}
