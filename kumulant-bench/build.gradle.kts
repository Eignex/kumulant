import org.gradle.jvm.tasks.Jar
import org.jetbrains.kotlin.gradle.tasks.KotlinJvmCompile

plugins {
    kotlin("multiplatform")
    kotlin("plugin.allopen")
    id("org.jetbrains.kotlinx.benchmark")
}

val koblasPin = providers.gradleProperty("koblasPin").get()

repositories {
    mavenCentral()
    maven("https://central.sonatype.com/repository/maven-snapshots/") {
        mavenContent { snapshotsOnly() }
    }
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
val benchJdk = 25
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
            implementation("org.jetbrains.kotlinx:kotlinx-benchmark-runtime:0.6.0")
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
    dependsOn("jvmBenchmarkGenerate")
    classpath += files(layout.buildDirectory.dir("benchmarks/jvm/resources"))
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    if (project.findProperty("kumulant.noSimd") != "true") {
        jvmArgs("--add-modules=jdk.incubator.vector")
    }
}

tasks.register("prepareBenchmark") {
    group = "bench"
    dependsOn("jvmBenchmarkJar")
    val java = javaToolchains.launcherFor {
        languageVersion.set(JavaLanguageVersion.of(benchJdk))
    }.map { it.executablePath.asFile.absolutePath }
    val output = layout.buildDirectory.file("benchmark-java")
    inputs.property("java", java)
    outputs.file(output)
    doLast { output.get().asFile.writeText(java.get() + "\n") }
}

tasks.withType<Jar>().matching { it.name == "jvmBenchmarkJar" }.configureEach {
    manifest.attributes["Multi-Release"] = "true"
}
