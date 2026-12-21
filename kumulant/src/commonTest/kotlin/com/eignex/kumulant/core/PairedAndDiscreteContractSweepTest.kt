package com.eignex.kumulant.core

import com.eignex.kumulant.schema.ops.logLoss
import com.eignex.kumulant.schema.ops.maeLoss
import com.eignex.kumulant.schema.ops.mseLoss
import com.eignex.kumulant.schema.ops.pinballLoss
import com.eignex.kumulant.schema.runtime.materialize
import com.eignex.kumulant.schema.spec.Accuracy
import com.eignex.kumulant.schema.spec.Auc
import com.eignex.kumulant.schema.spec.BloomFilter
import com.eignex.kumulant.schema.spec.ConfusionMatrix
import com.eignex.kumulant.schema.spec.CountMinSketch
import com.eignex.kumulant.schema.spec.Covariance
import com.eignex.kumulant.schema.spec.DiscreteStatSpec
import com.eignex.kumulant.schema.spec.HyperLogLog
import com.eignex.kumulant.schema.spec.PairedStatSpec
import com.eignex.kumulant.schema.spec.PairedSum
import com.eignex.kumulant.schema.spec.PlattCalibrator
import com.eignex.kumulant.schema.spec.Reliability
import com.eignex.kumulant.schema.spec.SpaceSaving
import kotlin.test.Test
import kotlin.test.assertEquals

class PairedAndDiscreteContractSweepTest {

    private val pairedSpecs: List<Pair<String, PairedStatSpec<*>>> = listOf(
        "PairedSum" to PairedSum,
        "Covariance" to Covariance,
        "MseLoss" to mseLoss(),
        "MaeLoss" to maeLoss(),
        "LogLoss" to logLoss(),
        "PinballLoss" to pinballLoss(tau = 0.5),
        "Auc" to Auc(),
        "Reliability" to Reliability(numBins = 8),
        "PlattCalibrator" to PlattCalibrator(),
        "ConfusionMatrix" to ConfusionMatrix(numClasses = 3),
        "Accuracy" to Accuracy(numClasses = 3),
    )

    private val discreteSpecs: List<Pair<String, DiscreteStatSpec<*>>> = listOf(
        "HyperLogLog" to HyperLogLog(),
        "BloomFilter" to BloomFilter(),
        "CountMinSketch" to CountMinSketch(),
        "SpaceSaving" to SpaceSaving(capacity = 8),
    )

    private val pairs = listOf(0.0 to 0.0, 1.0 to 1.0, 0.4 to 0.0, 0.75 to 1.0, 0.55 to 1.0, 0.2 to 0.0)
    private val keys = longArrayOf(0L, 1L, 2L, 1L, 0L, 2L, 1L)
    private val inertWeights = doubleArrayOf(0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)
    private val readAt = 8_000_000_000L

    @Test
    fun `zero and non-finite weights leave every paired stat unchanged`() {
        // Integer predictions also reach the classifiers' weight handling.
        for ((name, spec) in pairedSpecs) {
            for (weight in inertWeights) {
                for ((x, y) in listOf(1.0 to 0.0, 0.0 to 1.0)) {
                    val stat = spec.materialize()
                    pairs.forEachIndexed { i, (a, b) -> stat.update(a, b, i.toLong() * 1_000_000_000L, 1.0) }
                    val before = stat.read(readAt)

                    stat.update(x, y, readAt, weight)

                    assertEquals(before, stat.read(readAt), "$name x=$x y=$y weight=$weight")
                }
            }
        }
    }

    @Test
    fun `zero and non-finite weights leave every discrete stat unchanged`() {
        for ((name, spec) in discreteSpecs) {
            for (weight in inertWeights) {
                val stat = spec.materialize()
                keys.forEachIndexed { i, key -> stat.update(key, i.toLong() * 1_000_000_000L, 1.0) }
                val before = stat.read(readAt)

                stat.update(PROBE_KEY, readAt, weight)

                assertEquals(before, stat.read(readAt), "$name weight=$weight")
            }
        }
    }

    @Test
    fun `a negative weight is a no-op for every discrete sketch`() {
        val violations = mutableListOf<String>()
        for ((name, spec) in discreteSpecs) {
            val absorbing = spec.materialize()
            keys.forEachIndexed { i, k -> absorbing.update(k, i.toLong() * 1_000_000_000L, 1.0) }
            val baseline = absorbing.read(readAt)
            absorbing.update(PROBE_KEY, readAt, 1.0)
            if (absorbing.read(readAt) == baseline) {
                violations += "$name ignored a positive-weight key, so the negative case proves nothing"
                continue
            }

            val stat = spec.materialize()
            keys.forEachIndexed { i, k -> stat.update(k, i.toLong() * 1_000_000_000L, 1.0) }
            val before = stat.read(readAt)

            val thrown = runCatching { stat.update(PROBE_KEY, readAt, -1.0) }.exceptionOrNull()
            if (thrown != null) {
                violations += "$name threw on a negative weight: ${thrown.message}"
                continue
            }

            val after = stat.read(readAt)
            if (before != after) violations += "$name absorbed a negative-weight key: $before -> $after"
        }
        assertEquals(emptyList(), violations.map { it.take(110) }, "a sketch must drop a negative weight")
    }

    @Test
    fun `no paired stat throws on a non-finite value`() {
        val violations = mutableListOf<String>()
        for ((name, spec) in pairedSpecs) {
            val inf = Double.POSITIVE_INFINITY
            val probes = listOf(
                Double.NaN to 1.0,
                0.5 to Double.NaN,
                Double.NaN to Double.NaN,
                inf to 1.0,
                0.5 to inf,
                -inf to -inf,
            )
            for (probe in probes) {
                val stat = spec.materialize()
                pairs.forEachIndexed { i, (x, y) -> stat.update(x, y, i.toLong() * 1_000_000_000L, 1.0) }

                val thrown = runCatching { stat.update(probe.first, probe.second, readAt, 1.0) }.exceptionOrNull()
                if (thrown != null) violations += "$name threw on $probe: ${thrown.message}"
                runCatching { stat.read(readAt) }.exceptionOrNull()?.let {
                    violations += "$name threw reading back after $probe: ${it.message}"
                }
            }
        }
        assertEquals(emptyList(), violations.map { it.take(110) }, "a non-finite value must never throw")
    }

    @Test
    fun `reset returns every paired and discrete stat to its fresh state`() {
        val violations = mutableListOf<String>()
        for ((name, spec) in pairedSpecs) {
            val stat = spec.materialize()
            pairs.forEachIndexed { i, (x, y) -> stat.update(x, y, i.toLong() * 1_000_000_000L, 1.0) }
            stat.reset()
            val fresh = spec.materialize().read(readAt)
            if (fresh != stat.read(readAt)) violations += "$name: ${stat.read(readAt)} != fresh $fresh"
        }
        for ((name, spec) in discreteSpecs) {
            val stat = spec.materialize()
            keys.forEachIndexed { i, k -> stat.update(k, i.toLong() * 1_000_000_000L, 1.0) }
            stat.reset()
            val fresh = spec.materialize().read(readAt)
            if (fresh != stat.read(readAt)) violations += "$name: ${stat.read(readAt)} != fresh $fresh"
        }
        assertEquals(emptyList(), violations.toList(), "reset must restore the fresh state")
    }

    @Test
    fun `create returns independent paired stats with the requested concurrency`() {
        for ((name, spec) in pairedSpecs) {
            val original = spec.materialize()
            pairs.forEachIndexed { i, (x, y) -> original.update(x, y, i.toLong(), 1.0) }
            val before = original.read(readAt)
            val copy = original.create(Concurrency.Strict)
            val fresh = spec.materialize(Concurrency.Strict)
            assertEquals(Concurrency.Strict, copy.concurrency, name)
            assertEquals(fresh.read(readAt), copy.read(readAt), "$name copied accumulated state")

            pairs.forEachIndexed { i, (x, y) ->
                copy.update(x, y, i.toLong(), 1.0)
                fresh.update(x, y, i.toLong(), 1.0)
            }

            assertEquals(fresh.read(readAt), copy.read(readAt), "$name lost its configuration")
            assertEquals(before, original.read(readAt), "$name shares state with its copy")
        }
    }

    @Test
    fun `create returns independent discrete stats with the requested concurrency`() {
        for ((name, spec) in discreteSpecs) {
            val original = spec.materialize()
            keys.forEachIndexed { i, key -> original.update(key, i.toLong(), 1.0) }
            val before = original.read(readAt)
            val copy = original.create(Concurrency.Strict)
            val fresh = spec.materialize(Concurrency.Strict)
            assertEquals(Concurrency.Strict, copy.concurrency, name)
            assertEquals(fresh.read(readAt), copy.read(readAt), "$name copied accumulated state")

            keys.forEachIndexed { i, key ->
                copy.update(key, i.toLong(), 1.0)
                fresh.update(key, i.toLong(), 1.0)
            }

            assertEquals(fresh.read(readAt), copy.read(readAt), "$name lost its configuration")
            assertEquals(before, original.read(readAt), "$name shares state with its copy")
        }
    }

    private companion object {
        // Use an unseen key so a live-weight probe visibly changes every sketch.
        const val PROBE_KEY = 97L
    }
}
