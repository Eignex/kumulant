package com.eignex.kumulant.bench

import com.eignex.lab.bench.BenchContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.double
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.nio.file.Files
import java.nio.file.Path

internal fun runJmh(
    context: BenchContext, workload: Workload, settings: LabSettings, report: Path, java: List<String>,
): List<Double> {
    val result = report.resolve("results.json")
    val time = "${settings.targetMs}ms"
    val command = java + listOf("org.openjdk.jmh.Main", workload.filter,
        "-bm", "avgt", "-tu", "ns", "-foe", "true", "-t", workload.threads.toString(),
        "-f", settings.forks.toString(), "-wi", settings.warmups.toString(), "-i", settings.samples.toString(),
        "-w", time, "-r", time, "-rf", "json", "-rff", result.toString()) +
        workload.params.flatMap { (key, value) -> listOf("-p", "$key=$value") }
    context.execute(command, "benchmark.txt")
    return readSamples(Files.readString(result), workload, settings)
}

internal val nativeExecutables = mapOf(
    "benchmark" to "kumulant-bench/build/benchmarks/linuxX64/classes/linuxX64Benchmark.kexe",
    "quality" to "kumulant-bench/build/bin/linuxX64/choleskyQualityReleaseExecutable/choleskyQuality.kexe",
)

internal fun runNative(
    context: BenchContext, workload: Workload, settings: LabSettings, report: Path,
): List<Double> {
    val root = requireNotNull(context.worktree).toAbsolutePath()
    context.execute(listOf(root.resolve(nativeExecutables.getValue("quality")).toString()), "native-quality.txt")
    val config = report.resolve("configuration.txt")
    val progress = Files.createFile(report.resolve("progress.txt"))
    val cases = Files.createDirectory(report.resolve("cases"))
    val samples = report.resolve("samples.txt")
    val result = report.resolve("results.json")
    Files.write(config, listOf(
        "name:main", "configurationName:main", "compilationMode:Release", "reportFile:$result",
        "traceFormat:text", "reportFormat:json", "mode:avgt", "outputTimeUnit:ns", "threads:1",
        "warmups:${settings.warmups}", "iterations:${settings.samples}",
        "iterationTime:${settings.targetMs}", "iterationTimeUnit:ms", "include:${workload.filter}",
    ) + workload.params.map { (key, value) -> "param:$key=$value" })

    fun execute(action: String, vararg paths: Path) {
        context.execute(listOf(root.resolve(nativeExecutables.getValue("benchmark")).toString(),
            config.toString(), "--$action", progress.toString()) + paths.map(Path::toString), "$action.txt")
    }
    execute("list", cases)
    val selected = Files.list(cases).use { it.toList().singleOrNull() }
        ?: error("Expected one Native case for ${workload.id}")
    execute("benchmark", selected, samples)
    val results = Files.writeString(report.resolve("results.txt"), "$selected: ${Files.readString(samples).trim()}")
    execute("store-results", results)
    return readSamples(Files.readString(result), workload, settings)
}

internal fun readSamples(json: String, workload: Workload, settings: LabSettings): List<Double> {
    val row = Json.parseToJsonElement(json).jsonArray.single().jsonObject
    require(row.getValue("benchmark").jsonPrimitive.content == workload.benchmark)
    require(row.getValue("params").jsonObject.mapValues { it.value.jsonPrimitive.content } == workload.params)
    require(row.getValue("threads").jsonPrimitive.int == workload.threads)
    require(row.getValue("mode").jsonPrimitive.content == "avgt")
    val primary = row.getValue("primaryMetric").jsonObject
    require(primary.getValue("scoreUnit").jsonPrimitive.content == "ns/op")
    val forks = primary.getValue("rawData").jsonArray
    require(forks.size == settings.forks)
    return forks.flatMap { fork ->
        require(fork.jsonArray.size == settings.samples)
        fork.jsonArray.map { it.jsonPrimitive.double }
    }
}
