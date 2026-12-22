package com.eignex.kumulant.stat.regression.glm

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.fitLine
import com.eignex.kumulant.schema.optimizer.Adam
import com.eignex.kumulant.schema.optimizer.Sgd
import com.eignex.kumulant.stream.runConcurrently
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.SparseVector
import kotlin.math.abs
import kotlin.math.exp
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
class StochasticRegressionStatTest {

    @Test
    fun `Adam applies momentum at implicit zero features`() {
        val dense = StochasticRegressionStat(2, Adam())
        val sparse = dense.create()
        for (stat in listOf(dense, sparse)) stat.update(doubleArrayOf(1.0, 0.0), 1.0)

        dense.update(doubleArrayOf(0.0, 1.0), 1.0)
        sparse.update(SparseVector.of(2, intArrayOf(1), doubleArrayOf(1.0)), 1.0)

        assertEquals(dense.read().weights[0], sparse.read().weights[0])
    }

    @Test
    fun `a fully decayed L2 model retains the incoming gradient`() {
        val stat = StochasticRegressionStat(1, Sgd(ConstantRate(0.5)), penalty = Penalty.L2(1.0))

        stat.update(doubleArrayOf(1.0), 1.0, weight = 1100.0)

        assertEquals(550.0, stat.read().weights[0])
    }

    @Test
    fun `rejected L2 decay leaves the model unchanged`() {
        val stat = StochasticRegressionStat(1, Sgd(ConstantRate(1.0)), penalty = Penalty.L2(1.0))
        val before = stat.read()

        assertFailsWith<IllegalArgumentException> { stat.update(doubleArrayOf(1.0), 2.0) }

        assertEquals(before, stat.read())
    }

    @Test
    fun `concurrent reads preserve penalised updates in relaxed mode`() {
        val features = DoubleArray(32) { 1.0 }
        for (penalty in listOf(Penalty.L1(0.1), Penalty.L2(0.1))) {
            val stat = StochasticRegressionStat(32, penalty = penalty, concurrency = Concurrency.Relaxed)
            val serial = stat.create(Concurrency.None)
            repeat(100) { serial.update(features, 1.0) }

            runConcurrently(threads = 2, iterationsPerThread = 100) { thread, _ ->
                if (thread == 0) stat.update(features, 1.0) else stat.read()
            }

            assertEquals(serial.read(), stat.read(), "penalty=$penalty")
        }
    }

    @Test
    fun `Adam checkpoints resume from one complete step during concurrent updates`() {
        val features = DoubleArray(32) { 1.0 }
        for (mode in listOf(Concurrency.Strict, Concurrency.HighWrite)) {
            val stat = StochasticRegressionStat(32, Adam(), concurrency = mode)
            val serial = stat.create(Concurrency.None)
            val expected = List(101) {
                serial.update(features, 1.0)
                serial.read()
            }
            val restored = stat.create(Concurrency.None)

            runConcurrently(threads = 2, iterationsPerThread = 100) { thread, _ ->
                if (thread == 0) {
                    stat.update(features, 1.0)
                } else {
                    restored.restoreState(stat.exportState())
                    restored.update(features, 1.0)
                    assertEquals(expected[restored.step.toInt() - 1], restored.read(), "mode=$mode")
                }
            }
        }
    }

    @Test
    fun `read owns weights independently from the stat and other snapshots`() {
        val stat = StochasticRegressionStat(featureSize = 1, optimizer = Sgd(ConstantRate(0.1)))
        stat.update(doubleArrayOf(1.0), 1.0)
        val first = stat.read()
        val firstWeight = first.weights[0]
        stat.update(doubleArrayOf(1.0), -1.0)
        StochasticRegressionStat(featureSize = 1, optimizer = Sgd(ConstantRate(0.1))).also {
            it.update(doubleArrayOf(1.0), 1.0)
            stat.merge(it.read())
        }
        stat.reset()
        val second = stat.read()

        assertEquals(firstWeight, first.weights[0], 1e-12)
        assertEquals(0.0, second.weights[0], 1e-12)
        first.weights.values[0] = 99.0
        assertTrue(second.weights[0] != 99.0)
    }

    @Test
    fun `sgd should recover ground truth weights`() {
        val stat = StochasticRegressionStat(featureSize = 3, optimizer = Sgd(ConstantRate(0.05)))
        val truth = doubleArrayOf(1.5, -2.0, 0.5)
        fitLine(stat, truth, intercept = 0.3)
        val r = stat.read()
        for (i in truth.indices) {
            assertTrue(
                abs(r.weights[i] - truth[i]) < 0.1,
                "weight[$i]=${r.weights[i]} far from truth=${truth[i]}",
            )
        }
        assertTrue(abs(r.bias - 0.3) < 0.1, "bias=${r.bias} far from 0.3")
    }

    @Test
    fun `merge on SGD blends sample-weighted`() {
        val a = StochasticRegressionStat(featureSize = 2, optimizer = Sgd(ConstantRate(0.05)))
        val b = StochasticRegressionStat(featureSize = 2, optimizer = Sgd(ConstantRate(0.05)))
        val truth = doubleArrayOf(1.0, -1.0)
        fitLine(a, truth, intercept = 0.0, n = 2000, seed = 11L)
        fitLine(b, truth, intercept = 0.0, n = 2000, seed = 22L)
        a.merge(b.read())
        val r = a.read()
        assertEquals(4000.0, r.totalWeights, absoluteTolerance = 1e-9)
        for (i in truth.indices) {
            assertTrue(
                abs(r.weights[i] - truth[i]) < 0.15,
                "merged weight[$i]=${r.weights[i]} far from truth=${truth[i]}",
            )
        }
    }

    @Test
    fun `SGD with Logit link converges on classification data`() {
        val rng = Random(11)
        val stat = StochasticRegressionStat(
            featureSize = 2,
            optimizer = Sgd(ConstantRate(0.1)),
            link = Link.Logit,
        )
        repeat(3000) {
            val x = doubleArrayOf(rng.nextDouble() * 2 - 1, rng.nextDouble() * 2 - 1)
            val logit = 1.5 * x[0] - 1.5 * x[1]
            val p = 1.0 / (1.0 + exp(-logit))
            val y = if (rng.nextDouble() < p) 1.0 else 0.0
            stat.update(x, y, 1.0)
        }
        val snap = stat.read()
        assertTrue(snap.weights[0] > 0.0, "w[0] = ${snap.weights[0]} should be positive")
        assertTrue(snap.weights[1] < 0.0, "w[1] = ${snap.weights[1]} should be negative")
        val p1 = snap.predict(DenseVector.of(doubleArrayOf(1.0, -1.0)))
        assertTrue(p1 in 0.0..1.0)
    }

    @Test
    fun `SGD under Concurrency Relaxed converges with no penalty`() {
        val rng = Random(3)
        val stat = StochasticRegressionStat(
            featureSize = 2,
            optimizer = Sgd(ConstantRate(0.05)),
            concurrency = Concurrency.Relaxed,
        )
        repeat(1000) {
            val x = doubleArrayOf(rng.nextDouble() * 2 - 1, rng.nextDouble() * 2 - 1)
            stat.update(x, y = 1.0 * x[0] - 2.0 * x[1], weight = 1.0)
        }
        val snap = stat.read()
        assertTrue(abs(snap.weights[0] - 1.0) < 0.3, "w[0] = ${snap.weights[0]}")
        assertTrue(abs(snap.weights[1] - (-2.0)) < 0.3, "w[1] = ${snap.weights[1]}")
    }

    @Test
    fun `SGD with lazy L1 induces sparsity on the irrelevant coordinate`() {
        val rng = Random(4)
        val stat = StochasticRegressionStat(
            featureSize = 3,
            optimizer = Sgd(ConstantRate(0.05)),
            penalty = Penalty.L1(0.01),
        )
        repeat(2000) {
            val x = doubleArrayOf(rng.nextDouble(), rng.nextDouble(), rng.nextDouble())
            stat.update(x, y = 1.5 * x[0], weight = 1.0)
        }
        val snap = stat.read()
        assertTrue(snap.weights[0] > 0.5, "w[0]=${snap.weights[0]} should be substantially positive")
        assertTrue(
            abs(snap.weights[1]) < snap.weights[0],
            "w[1]=${snap.weights[1]} should be smaller than w[0]=${snap.weights[0]}",
        )
        assertTrue(
            abs(snap.weights[2]) < snap.weights[0],
            "w[2]=${snap.weights[2]} should be smaller than w[0]=${snap.weights[0]}",
        )
    }

    @Test
    fun `SGD with lazy L2 shrinks weights toward zero`() {
        val rng = Random(5)
        val statL2 = StochasticRegressionStat(
            featureSize = 2,
            optimizer = Sgd(ConstantRate(0.05)),
            penalty = Penalty.L2(0.5),
        )
        val statNoReg = StochasticRegressionStat(
            featureSize = 2,
            optimizer = Sgd(ConstantRate(0.05)),
        )
        repeat(500) {
            val x = doubleArrayOf(rng.nextDouble(), rng.nextDouble())
            statL2.update(x, y = 5.0 * x[0] + 3.0 * x[1], weight = 1.0)
            statNoReg.update(x, y = 5.0 * x[0] + 3.0 * x[1], weight = 1.0)
        }
        val l2 = statL2.read()
        val no = statNoReg.read()
        assertTrue(abs(l2.weights[0]) <= abs(no.weights[0]) + 0.05)
        assertTrue(abs(l2.weights[1]) <= abs(no.weights[1]) + 0.05)
    }

    @Test
    fun `l2 accepts a large observation weight`() {
        val stat = StochasticRegressionStat(
            featureSize = 2,
            optimizer = Sgd(ConstantRate(0.01)),
            penalty = Penalty.L2(0.1),
        )
        stat.update(DenseVector.of(doubleArrayOf(1.0, 0.5)), 1.0, 0L, weight = 1000.0)
        val w = stat.read().weights.toDoubleArray()
        for (v in w) assertTrue(v.isFinite(), "weight $v not finite")
    }

    @Test
    fun `a stat merged into a fresh one resumes the learning rate schedule`() {
        val optimizer = Sgd(StepDecay(eta = 1.0, k = 1.0))
        val trained = StochasticRegressionStat(featureSize = 1, optimizer = optimizer)
        val rng = Random(3)
        repeat(500) {
            val x = rng.nextDouble()
            trained.update(DenseVector.of(doubleArrayOf(x)), 2.0 * x + 1.0)
        }
        val merged = StochasticRegressionStat(featureSize = 1, optimizer = optimizer)
        merged.merge(trained.read())
        val x = DenseVector.of(doubleArrayOf(0.5))
        trained.update(x, 10.0)
        merged.update(x, 10.0)
        assertEquals(trained.read().weights[0], merged.read().weights[0], 1e-12)
    }
}
