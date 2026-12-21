package com.eignex.kumulant.bench

import com.eignex.lab.bench.BenchCase
import com.eignex.lab.bench.BenchCli
import com.eignex.lab.bench.BenchContext
import com.eignex.lab.bench.BenchDescriptor
import com.eignex.lab.bench.BenchMetric
import com.eignex.lab.bench.BenchRequest
import com.eignex.lab.bench.BenchResources
import com.eignex.lab.bench.BenchResult
import com.eignex.lab.bench.BenchStatus
import com.eignex.lab.bench.BenchSuite
import com.eignex.lab.bench.MetricDirection
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import java.nio.file.Files
import java.nio.file.Path

fun main(args: Array<String>) = BenchCli.execute(KumulantLabSuite, args)

internal class LabSettings(p: Map<String, String>) {
    val mode = p["mode"] ?: "jvm-simd"
    val native = mode == "native"
    val platform = p["platform"] ?: "linux"
    val arch = p["arch"] ?: "x86_64"
    val warmups = p["warmups"]?.toInt() ?: 5
    val samples = p["samples"]?.toInt() ?: 5
    val targetMs = p["target-ms"]?.toInt() ?: 200
    val forks = p["forks"]?.toInt() ?: if (native) 1 else 2
    private val timeout = p["case-timeout"]?.toLong() ?: 300L

    init {
        require(mode in setOf("jvm-scalar", "jvm-simd", "native"))
        require(platform in setOf("linux", "mac", "windows") && arch in setOf("arm64", "x86_64"))
        // kotlinx-benchmark 0.6 times each Native iteration independently of warmup.
        require(warmups >= 0 && samples > 0 && targetMs in 1..60000 && forks > 0 && timeout in 1..7200)
        if (native) {
            require(platform == "linux" && arch == "x86_64") { "Native requires linux/x86_64" }
            require(forks == 1) { "Native runs one process per arm" }
        }
    }

    fun checkHost() {
        val os = System.getProperty("os.name").lowercase().substringBefore(' ')
        val cpu = when (val name = System.getProperty("os.arch")) {
            "amd64" -> "x86_64"
            "aarch64" -> "arm64"
            else -> name
        }
        check(os == platform && cpu == arch) { "Expected $platform/$arch, running on $os/$cpu" }
    }

    fun resources(workload: Workload): BenchResources {
        require(!native || workload.threads == 1) { "Shared workloads require the JVM" }
        return BenchResources(workload.threads, 2048, timeout, setOf("platform:$platform", "arch:$arch"))
    }
}

internal object KumulantLabSuite : BenchSuite {
    private val keys = setOf("mode", "platform", "arch", "operation", "case", "warmups", "samples",
        "target-ms", "forks", "case-timeout")

    override fun describe() = BenchDescriptor("kumulant-bench", "Paired stat, bandit and numerical workloads")

    override fun plan(request: BenchRequest): List<BenchCase> {
        val p = request.parameters
        require(p.keys.all { it in keys }) { "Unknown parameters: ${p.keys - keys}" }
        require(("case" in p) xor ("operation" in p)) { "Select one case or operation" }
        val settings = LabSettings(p)
        val selected = workloads.filter { it.id == p["case"] || it.operation == p["operation"] }
        require(selected.isNotEmpty()) { "No workloads matched. List them with benchmark.sh --cases" }
        return selected.map {
            // Executables belong to the revision. Only the workload identifies a pair across builds.
            BenchCase(it.id, p - "operation" + ("case" to it.id) + ("mode" to settings.mode),
                settings.resources(it), attributes = if (settings.native) nativeExecutables else emptyMap())
        }
    }

    override fun run(case: BenchCase, context: BenchContext): BenchResult {
        require(plan(BenchRequest(case.parameters)).single() == case) { "Invalid frozen case" }
        val workload = workloads.single { it.id == case.id }
        val settings = LabSettings(case.parameters)
        val result = try {
            settings.checkHost()
            val report = Files.createDirectory(context.reportPath())
            val java = listOf(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-Xms512m", "-Xmx512m", "-XX:+UseSerialGC",
                "-XX:ActiveProcessorCount=${workload.threads}", "-Djava.io.tmpdir=${context.outputDirectory}") +
                (if (settings.mode == "jvm-simd") listOf("-Dkoblas.engine=simd", "--add-modules=jdk.incubator.vector")
                else listOf("-Dkoblas.engine=scalar")) +
                listOf("-cp", System.getProperty("java.class.path"))
            context.execute(java + listOf("com.eignex.kumulant.bench.BenchmarkMainKt", "--quality"), "quality.txt")
            val samples = if (settings.native) runNative(context, workload, settings, report)
            else runJmh(context, workload, settings, report, java)
            val backend = if (settings.native) {
                Files.readAllLines(report.resolve("native-quality.txt"))
                    .first { it.startsWith("Cholesky backend: ") }.substringAfter(": ")
            } else {
                Files.readAllLines(report.resolve("quality.txt"))
                    .single { it.startsWith("backend=") }.substringAfter('=').substringBefore(';')
            }
            measurement(workload, settings, samples, backend)
        } catch (failure: Exception) {
            BenchResult(case.id, BenchStatus.FAILED, message = failure.message ?: failure.javaClass.name)
        }
        return result.copy(artifacts = context.artifacts())
    }
}

internal fun BenchContext.execute(command: List<String>, log: String) {
    val exit = process(command, "report/$log")
    check(exit == 0) { "Exit $exit, see $log" }
}

internal fun measurement(
    workload: Workload, settings: LabSettings, samples: List<Double>, backend: String,
): BenchResult {
    require(samples.size.toLong() == settings.samples.toLong() * settings.forks) { "Incomplete measurement" }
    require(samples.all { it.isFinite() && it > 0 }) { "Invalid timing sample" }
    val sorted = samples.sorted()
    val median = sorted[(sorted.size - 1) / 2] / 2 + sorted[sorted.size / 2] / 2
    return BenchResult(workload.id,
        metrics = listOf(BenchMetric("median_ns", median, "ns/op", MetricDirection.LOWER)),
        details = buildJsonObject {
            put("mode", settings.mode)
            put("platform", settings.platform)
            put("arch", settings.arch)
            put("backend", backend)
            put("benchmark", workload.benchmark)
            put("operationsPerInvocation", workload.batchSize)
            put("forks", settings.forks)
            put("samplesPerFork", settings.samples)
            put("warmups", settings.warmups)
            put("targetMs", settings.targetMs)
            putJsonArray("samplesNs") { samples.forEach { add(it) } }
        })
}
