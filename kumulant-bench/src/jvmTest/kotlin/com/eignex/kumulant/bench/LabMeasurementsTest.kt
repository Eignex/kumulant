package com.eignex.kumulant.bench

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class LabMeasurementsTest {
    private val workload = workloads.single { it.id == "bandit+MultiArmed/Thompson" }
    private val settings = LabSettings(mapOf("samples" to "2"))
    private val report = """[{
        "benchmark":"com.eignex.kumulant.bench.BanditBenchmark.cycle",
        "params":{"policy":"MultiArmed/Thompson"}, "mode":"avgt", "threads":1,
        "primaryMetric":{"scoreUnit":"ns/op","rawData":[[2.0,1.0],[3.0,4.0]]}
    }]"""

    @Test fun `all iterations across forks are retained`() {
        assertEquals(listOf(2.0, 1.0, 3.0, 4.0), readSamples(report, workload, settings))
    }

    @Test fun `measurements must match the planned workload and units`() {
        for ((key, replacement) in listOf("cycle" to "other", "Thompson" to "UCB1", "avgt" to "thrpt",
            "ns/op" to "us/op", "2.0,1.0" to "2.0", "],[3.0" to ",3.0")) {
            assertFailsWith<IllegalArgumentException> {
                readSamples(report.replace(key, replacement), workload, settings)
            }
        }
    }
}
