plugins {
    id("com.eignex.kmp")
    id("com.eignex.publish.github")
    kotlin("plugin.serialization")
}

eignexPublish {
    description.set("Streaming statistics, sketches, and online bandits for Kotlin/KMP.")
    githubRepo.set("Eignex/kumulant")
}

repositories {
    ivy {
        url = uri("https://github.com/Eignex/kbuild/releases/download")
        patternLayout { artifact("v[revision]/[artifact]-[revision](-[classifier]).[ext]") }
        metadataSources { gradleMetadata() }
        content { includeModule("com.eignex", "kbuild-platform") }
    }
    maven("https://central.sonatype.com/repository/maven-snapshots/") {
        mavenContent { snapshotsOnly() }
    }
}

val utilPin = "0.0.1-ci.50544410255.1-20261219.215402-1"
val koblasPin = "0.1.1-ci.50547083846.1-20261219.222040-1"
val skemaPin = "0.4.1-20261215.102552-4"

// Routine checks cover JVM + Linux x64; release validation opts into all desktop and cloud targets.
val fullTargets = providers.gradleProperty("targets.full").isPresent

eignexBuild {
    jvmToolchain.set(17)
    abiValidationEnabled.set(fullTargets)
}

@CacheableTask
abstract class GenerateConformanceFixture : DefaultTask() {
    @get:InputFile
    @get:PathSensitive(PathSensitivity.RELATIVE)
    abstract val fixture: RegularFileProperty

    @get:OutputDirectory
    abstract val outputDirectory: DirectoryProperty

    @TaskAction
    fun generate() {
        val literal = fixture.get().asFile.readText().replace("$", "\${'$'}")
        val output = outputDirectory.get().file("com/eignex/kumulant/schema/PortableExpressionFixture.kt").asFile
        output.parentFile.mkdirs()
        output.writeText(
            "@file:Suppress(\"MaxLineLength\")\n\n" +
                "package com.eignex.kumulant.schema\n\n" +
                "internal const val PORTABLE_EXPRESSION_FIXTURE: String = \"\"\"$literal\"\"\"\n",
        )
    }
}

val generateConformanceFixture = tasks.register<GenerateConformanceFixture>("generateConformanceFixture") {
    fixture.set(layout.projectDirectory.file("src/commonTest/resources/portable-expression/conformance.json"))
    outputDirectory.set(layout.buildDirectory.dir("generated/conformanceFixture/kotlin"))
}

kotlin {
    jvm()
    linuxX64()
    if (fullTargets) {
        linuxArm64()
        macosArm64(); mingwX64()
    }

    applyDefaultHierarchyTemplate()
    sourceSets {
        commonTest.get().kotlin.srcDir(generateConformanceFixture.flatMap { it.outputDirectory })
        commonMain.dependencies {
            api("com.eignex:util:$utilPin") {
                version { strictly(utilPin) }
            }
            implementation("com.eignex:koblas:$koblasPin") {
                version { strictly(koblasPin) }
            }
            api("com.eignex:skema:$skemaPin") {
                version { strictly(skemaPin) }
            }
            compileOnly("org.jetbrains.kotlinx:kotlinx-serialization-core")
            compileOnly("org.jetbrains.kotlinx:kotlinx-serialization-json")
        }
        commonTest.dependencies {
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-core")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-json")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-protobuf")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-cbor")
        }
    }
}

// Dependency, generated serializer and test harness bytecode is outside this module's coverage report.
kover {
    currentProject {
        instrumentation {
            includedClasses.add("com.eignex.kumulant.*")
            excludedClasses.addAll("com.eignex.kumulant.*Test", "com.eignex.kumulant.*Test\$*")
            excludedClasses.add("com.eignex.kumulant.*\$\$serializer")
        }
    }
}

// Timestamped KMP roots redirect to mutable platform snapshots. Publish constraints so downstream
// Gradle consumers resolve the same binaries as this build.
dependencies {
    constraints {
        for (module in listOf("jvm", "linuxx64", "linuxarm64", "macosarm64", "mingwx64")) {
            add("commonMainImplementation", "com.eignex:koblas-$module:$koblasPin") {
                version { strictly(koblasPin) }
            }
        }
        for ((library, pinned) in mapOf("util" to utilPin, "skema" to skemaPin)) {
            for (module in listOf("jvm", "linuxx64", "linuxarm64", "macosarm64", "mingwx64")) {
                add("commonMainApi", "com.eignex:$library-$module:$pinned") {
                    version { strictly(pinned) }
                }
            }
        }
    }
}

// Dokka site is the canonical user documentation. Module-level and per-package prose
// lives in adjacent .md files; compile-checked examples live under
// src/commonMain/kotlin/com/eignex/kumulant/samples and are referenced with `@sample`.
dokka {
    moduleName.set("kumulant")
    dokkaSourceSets.configureEach {
        sourceLink {
            localDirectory.set(projectDir.resolve("src"))
            val sub = projectDir.relativeTo(rootDir).invariantSeparatorsPath
            val prefix = if (sub.isEmpty()) "src" else "$sub/src"
            remoteUrl("https://github.com/Eignex/${rootProject.name}/blob/main/$prefix")
            remoteLineSuffix.set("#L")
        }
    }
    dokkaSourceSets.named("commonMain") {
        includes.from(
            "module.md",
            "src/commonMain/kotlin/com/eignex/kumulant/core/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/summary/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/regression/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/quantile/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/cardinality/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/sketch/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/event/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/rate/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/change/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/decay/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/forecast/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/score/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/anomaly/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/calibration/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/regression/glm/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/stat/regression/tree/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/math/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/bandit/univariate/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/bandit/contextual/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/schema/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/schema/spec/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/schema/expr/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/schema/runtime/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/schema/ops/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/schema/optimizer/package.md",
            "src/commonMain/kotlin/com/eignex/kumulant/bandit/package.md",
        )
        samples.from("src/commonMain/kotlin/com/eignex/kumulant/samples")
    }
}
