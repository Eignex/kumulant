import org.gradle.jvm.tasks.Jar

import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.jetbrains.kotlin.gradle.tasks.KotlinJvmCompile
import org.jetbrains.kotlin.gradle.dsl.KotlinMultiplatformExtension

plugins {
    kotlin("multiplatform")
    kotlin("plugin.allopen")
    id("org.jetbrains.kotlinx.benchmark")
}

val koblasPin = "0.1.1-ci.50783716190.1-20261221.104854-1"

repositories {
    mavenCentral()
    maven("https://central.sonatype.com/repository/maven-snapshots/") {
        mavenContent { snapshotsOnly() }
    }
}

// SIMD benchmarks require Java 25; the published library uses the shared Java 17 baseline.
val benchJdk = 25

repositories {
    exclusiveContent {
        forRepository {
            ivy {
                name = "labBenchReleases"
                url = uri(providers.gradleProperty("labBenchRepository")
                    .getOrElse("https://github.com/Eignex/eignex-lab/releases/download"))
                patternLayout { artifact("lab-bench-v[revision]/[artifact]-[revision](-[classifier]).[ext]") }
                metadataSources { gradleMetadata() }
            }
        }
        filter { includeModule("com.eignex", "lab-bench") }
    }
}
val labBenchVersion = providers.gradleProperty("labBenchVersion").getOrElse("0.1.1")

kotlin {
    applyDefaultHierarchyTemplate()
    jvmToolchain(benchJdk)

    jvm()
    linuxX64 {
        binaries.executable("choleskyQuality") {
            entryPoint = "com.eignex.kumulant.bench.main"
        }
    }

    sourceSets {
        commonMain.dependencies {
            implementation(project(":kumulant"))
            implementation("com.eignex:koblas:$koblasPin") {
                version { strictly(koblasPin) }
            }
            implementation("org.jetbrains.kotlinx:kotlinx-benchmark-runtime:0.4.17")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-core:1.12.0")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.12.0")
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
        }
        jvmMain.dependencies { implementation("com.eignex:lab-bench:$labBenchVersion") }
        jvmTest.dependencies {
            implementation(kotlin("test-junit"))
        }
    }
}

dependencies {
    constraints {
        for (module in listOf("jvm", "linuxx64")) {
            add("commonMainImplementation", "com.eignex:koblas-$module:$koblasPin") {
                version { strictly(koblasPin) }
            }
        }
    }
}

allOpen {
    annotation("org.openjdk.jmh.annotations.State")
}

benchmark {
    targets {
        register("jvm")
        // kotlinx-benchmark resolves the Kotlin/Native host while wiring Native tasks, which fails on
        // Linux arm64; JVM benchmarks still run there.
        val linuxArm64Host = System.getProperty("os.name") == "Linux" && System.getProperty("os.arch") == "aarch64"
        if (!linuxArm64Host) register("linuxX64")
    }
    reportsDir = providers.gradleProperty("bench.output").getOrElse("build/reports/benchmarks")
    configurations {
        named("main") {
            val smoke = providers.gradleProperty("bench.smoke").getOrElse("false").toBoolean()
            warmups = providers.gradleProperty("bench.warmups").orNull?.toInt() ?: if (smoke) 1 else 3
            iterations = providers.gradleProperty("bench.iterations").orNull?.toInt() ?: if (smoke) 2 else 5
            iterationTime = providers.gradleProperty("bench.iterationTime").orNull?.toLong() ?: if (smoke) 100L else 1000L
            iterationTimeUnit = providers.gradleProperty("bench.iterationTimeUnit").getOrElse("ms")
            reportFormat = "json"
            include(providers.gradleProperty("bench.filter").getOrElse(".*(UpdateThroughputBenchmark.update|BanditBenchmark.cycle)"))
            param("name", *providers.gradleProperty("bench.stats").getOrElse("SumStat").split(',').toTypedArray())
            param("policy", *providers.gradleProperty("bench.policies").getOrElse("MultiArmed/Thompson").split(',').toTypedArray())
            param("concurrency", "None")
            providers.gradleProperty("bench.mode").orNull?.let { mode = it }
            providers.gradleProperty("bench.timeUnit").orNull?.let { outputTimeUnit = it }
            for ((key, value) in providers.gradlePropertiesPrefixedBy("bench.param.").get()) {
                param(key.removePrefix("bench.param."), *value.split(',').toTypedArray())
            }
        }
    }
}

tasks.withType<KotlinJvmCompile>().configureEach {
    compilerOptions.freeCompilerArgs.add("-Xadd-modules=jdk.incubator.vector")
}
tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    if (project.findProperty("kumulant.noSimd") != "true") {
        jvmArgs("--add-modules=jdk.incubator.vector")
    }
}

abstract class PrepareBenchmark : DefaultTask() {
    @get:Input abstract val javaExecutable: Property<String>
    @get:Input abstract val dependencyCoordinates: ListProperty<String>
    @get:OutputFile abstract val javaFile: RegularFileProperty
    @get:OutputFile abstract val dependencyFile: RegularFileProperty

    @TaskAction
    fun writeJava() {
        javaFile.get().asFile.apply { parentFile.mkdirs(); writeText(javaExecutable.get() + "\n") }
        dependencyFile.get().asFile.writeText(dependencyCoordinates.get().joinToString("\n", postfix = "\n"))
    }
}

tasks.register<PrepareBenchmark>("prepareBenchmark") {
    group = "bench"
    description = "Build the JMH harness and record its toolchain Java executable."
    dependsOn("jvmBenchmarkJar")
    javaExecutable.set(javaToolchains.launcherFor {
        languageVersion.set(JavaLanguageVersion.of(benchJdk))
    }.map { it.executablePath.asFile.absolutePath })
    javaFile.set(layout.buildDirectory.file("benchmark-java"))
    dependencyFile.set(layout.buildDirectory.file("benchmark-dependencies.txt"))
    for (name in listOf("jvmRuntimeClasspath", "linuxX64CompileKlibraries")) {
        dependencyCoordinates.addAll(configurations.named(name).map { configuration ->
            configuration.incoming.resolutionResult.allComponents
                .mapNotNull { it.id as? ModuleComponentIdentifier }
                .filter { it.group == "com.eignex" && it.module.startsWith("koblas") }
                .map { "$name=${it.group}:${it.module}:${it.version}" }
                .sorted()
                .also { check(it.isNotEmpty()) { "Koblas is missing from $name" } }
        })
    }
}

tasks.withType<Jar>().matching { it.name == "jvmBenchmarkJar" }.configureEach {
    manifest.attributes["Multi-Release"] = "true"
    dependsOn("jvmJar", ":kumulant:jvmJar")
    // Project outputs must be inputs even when their JARs do not exist during configuration.
    from(kotlin.jvm().compilations.getByName("main").output.allOutputs)
    from(project(":kumulant").extensions.getByType<KotlinMultiplatformExtension>()
        .jvm().compilations.getByName("main").output.allOutputs)
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}
