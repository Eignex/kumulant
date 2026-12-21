package com.eignex.kumulant.bench

import org.openjdk.jmh.runner.BenchmarkList

internal data class Workload(
    val operation: String,
    val benchmark: String,
    val params: Map<String, String>,
    val threads: Int = 1,
    val batchSize: Int = 1,
) {
    val id = when (operation) {
        "stat" -> "stat+${params.getValue("name")}"
        "bandit" -> "bandit+${params.getValue("policy")}"
        "shared" -> "shared+${params.getValue("name")}+${params.getValue("concurrency")}+$threads"
        else -> operation + params.entries.joinToString("") { "+${it.key}=${it.value}" }
    }
    // Native prefixes the suite only for filtering. Both JSON reports use the fully qualified method.
    val filter = "(^|[.])" + benchmark.replace(".", "[.]") + "$"
}

// Both engines compile the common benchmarks. Read their parameter grids from the generated JMH index.
internal val workloads: List<Workload> by lazy {
    val index = requireNotNull(BenchmarkList::class.java.getResourceAsStream("/META-INF/BenchmarkList"))
    index.use(BenchmarkList::readBenchmarkList).flatMap { entry ->
        val benchmark = entry.username
        when (val name = benchmark.removePrefix("com.eignex.kumulant.bench.")) {
            "UpdateThroughputBenchmark.update" -> buildList {
                for (spec in allSpecs) {
                    add(Workload("stat", benchmark, mapOf("name" to spec.name, "concurrency" to "None"),
                        batchSize = STAT_BENCHMARK_BATCH_SIZE))
                }
                for (stat in sharedStats) for (level in sharedLevels) {
                    add(Workload("shared", benchmark, mapOf("name" to stat, "concurrency" to level),
                        threads = 4, batchSize = STAT_BENCHMARK_BATCH_SIZE))
                }
            }
            "BanditBenchmark.cycle" -> allBanditSpecs.map {
                Workload("bandit", benchmark, mapOf("policy" to it.name), batchSize = BANDIT_ROUNDS)
            }
            else -> {
                var grid = listOf(emptyMap<String, String>())
                for ((key, values) in entry.params.orElse(emptyMap()).toSortedMap()) {
                    grid = grid.flatMap { row -> values.map { row + (key to it) } }
                }
                grid.map { Workload(name, benchmark, it) }
            }
        }
    }.sortedBy { it.id }
}
