package com.eignex.kumulant.bench

import com.eignex.lab.bench.BenchRequest
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class LabAdapterTest {
    private fun plan(vararg parameters: Pair<String, String>) = KumulantLabSuite.plan(BenchRequest(mapOf(*parameters)))

    @Test fun `stat and policy operations expand the fixture registries`() {
        assertEquals(allSpecs.map { "stat+${it.name}" }.sorted(), plan("operation" to "stat").map { it.id })
        assertEquals(allBanditSpecs.map { "bandit+${it.name}" }.sorted(), plan("operation" to "bandit").map { it.id })
    }

    @Test fun `every case has a unique workload identity`() {
        assertEquals(workloads.size, workloads.distinctBy { it.id }.size)
    }

    @Test fun `matrix cases pair across engines without sharing revision binaries`() {
        val id = "CholeskyFactorBenchmark.factor+matrixCase=precision:8"
        val cases = listOf("jvm-scalar", "jvm-simd", "native").map {
            plan("case" to id, "mode" to it).single()
        }

        assertTrue(cases.all { it.id == id && it.inputs.isEmpty() })
        assertEquals(setOf("platform:linux", "arch:x86_64"), cases.last().resources.requiredTags)
        assertEquals(setOf("benchmark", "quality"), cases.last().attributes.keys)
    }

    @Test fun `operation plans replay as individual cases with all dimensions fixed`() {
        val cases = plan("operation" to "PredictionKernelBenchmark.linearPredict", "arch" to "arm64")
        val selected = cases.single {
            it.id == "PredictionKernelBenchmark.linearPredict+densityPercent=10+featureSize=32+numClasses=4"
        }

        assertEquals(36, cases.size)
        assertEquals(setOf("platform:linux", "arch:arm64"), selected.resources.requiredTags)
        assertEquals(selected, KumulantLabSuite.plan(BenchRequest(selected.parameters)).single())
    }

    @Test fun `case filters match both engine names and exclude longer method names`() {
        val workload = workloads.single { it.id == "CholeskySolveBenchmark.solveMatrix+shape=32x1" }
        val filter = Regex(workload.filter)

        assertTrue(filter.containsMatchIn(workload.benchmark))
        assertTrue(filter.containsMatchIn("CholeskySolveBenchmark.${workload.benchmark}"))
        assertTrue(!filter.containsMatchIn("${workload.benchmark}Into"))
    }

    @Test fun `shared timings reserve one CPU per writer`() {
        val case = plan("case" to "shared+MeanStat+Strict+4").single()

        assertEquals(4, case.resources.cpus)
    }

    @Test fun `unsupported or ambiguous requests fail before execution`() {
        for (parameters in listOf(
            mapOf("mode" to "unknown"), mapOf("operation" to "stat"), mapOf("case" to "stat+unknown"),
            mapOf("case" to "shared+RateStat+None+4"), mapOf("case" to "stat+SumStat+ignored"),
            mapOf("mode" to "native", "arch" to "arm64"), mapOf("platform" to "other"),
            mapOf("mode" to "native", "case" to "shared+SumStat+Strict+4"),
            mapOf("mode" to "native", "forks" to "2"),
            mapOf("argv" to "[]"), mapOf("case-timeout" to "0"), mapOf("samples" to "0"),
            mapOf("target-ms" to "-1"), mapOf("forks" to "0"), mapOf("warmups" to "-1"),
        )) {
            assertFailsWith<IllegalArgumentException>(parameters.toString()) {
                KumulantLabSuite.plan(BenchRequest(mapOf("case" to "stat+SumStat") + parameters))
            }
        }
    }

    @Test fun `median compares batch times and retains samples in measurement order`() {
        val workload = workloads.single { it.id == "stat+SumStat" }
        val settings = LabSettings(mapOf("samples" to "2"))
        val result = measurement(workload, settings, listOf(10.0, 3.0, 1.0, 5.0), "scalar")

        assertEquals(4.0, result.metrics.single().value)
        val details = requireNotNull(result.details)
        assertEquals("4096", details.getValue("operationsPerInvocation").jsonPrimitive.content)
        assertEquals("[10.0,3.0,1.0,5.0]", details.getValue("samplesNs").jsonArray.toString())
    }

    @Test fun `invalid or incomplete timings cannot produce a median`() {
        val workload = workloads.single { it.id == "stat+SumStat" }
        val settings = LabSettings(mapOf("samples" to "1", "forks" to "1"))
        for (samples in listOf(emptyList(), listOf(0.0), listOf(Double.NaN), listOf(Double.POSITIVE_INFINITY))) {
            assertFailsWith<IllegalArgumentException> { measurement(workload, settings, samples, "scalar") }
        }
    }
}
