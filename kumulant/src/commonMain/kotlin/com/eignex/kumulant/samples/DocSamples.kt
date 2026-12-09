// Referenced only from KDoc @sample directives, which the compiler does not see as usages.
@file:Suppress("unused")

package com.eignex.kumulant.samples

import com.eignex.kumulant.bandit.materialize
import com.eignex.kumulant.bandit.univariate.BoltzmannSpec
import com.eignex.kumulant.bandit.univariate.MultiArmedSpec
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.schema.runtime.StatGroup
import com.eignex.kumulant.schema.runtime.StatSchema
import com.eignex.kumulant.schema.runtime.materialize
import com.eignex.kumulant.schema.spec.Mean
import com.eignex.kumulant.schema.spec.Moments
import com.eignex.kumulant.schema.spec.Rate
import com.eignex.kumulant.schema.spec.SeriesStatSpec
import com.eignex.kumulant.schema.spec.StatSpec
import com.eignex.kumulant.schema.statStateModule
import com.eignex.kumulant.stat.regression.glm.StochasticRegressionStat
import com.eignex.kumulant.stat.regression.glm.UnivariateRegressionStat
import com.eignex.kumulant.stat.summary.MeanStat
import com.eignex.kumulant.stat.summary.SumStat
import com.eignex.skema.SchemaJson
import kotlinx.serialization.PolymorphicSerializer
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlin.random.Random

internal fun basicMeanLifecycle() {
    val mean = MeanStat()
    for (x in doubleArrayOf(1.0, 2.0, 3.0)) mean.update(x)
    val snapshot = mean.read()
    println(snapshot.mean) // 2.0

    val peer = MeanStat()
    for (x in doubleArrayOf(4.0, 5.0)) peer.update(x)
    mean.merge(peer.read())
    println(mean.read().mean) // 3.0
}

internal fun perStatConcurrency() {
    val hits = SumStat(concurrency = Concurrency.HighWrite)
    val ols = UnivariateRegressionStat(concurrency = Concurrency.Strict)
    hits.update(1.0)
    ols.update(x = 1.0, y = 2.0)
}

internal fun schemaDeclarationAndRead() {
    val telemetry = object : StatSchema() {
        val latencyMean by series(Mean)
        val errorRate by series(Rate)
    }
    val group = StatGroup(telemetry, concurrency = Concurrency.Strict)
    group.update(42.0)
    val results = group.read()
    println(results[telemetry.latencyMean].mean)
}

internal fun specRoundTrip() {
    val spec: StatSpec = Mean
    val json = SchemaJson.encodeToString(spec)
    val decoded = SchemaJson.decodeFromString<StatSpec>(json)
    val live = (decoded as SeriesStatSpec<*>).materialize(Concurrency.None)
    live.update(1.0)
}

internal fun regressionUpdate() {
    val sgd = StochasticRegressionStat(featureSize = 3)
    sgd.update(doubleArrayOf(0.5, 1.0, -0.2), y = 1.5)
    val r = sgd.read()
    println(r.weights)
}

internal fun persistAndRestore() {
    val format = Json {
        serializersModule = statStateModule
        allowSpecialFloatingPointValues = true
    }
    val stateSerializer = PolymorphicSerializer(StatState::class)
    val live = Moments.materialize()
    for (x in doubleArrayOf(1.0, 2.5, 4.0)) live.update(x)
    val saved = format.encodeToString(stateSerializer, live.exportState())

    val restored = Moments.materialize()
    restored.restoreState(format.decodeFromString(stateSerializer, saved))
    println(restored.read() == live.read()) // true
}

internal fun persistAndRestoreBandit() {
    val format = Json {
        serializersModule = statStateModule
        allowSpecialFloatingPointValues = true
    }
    val stateSerializer = PolymorphicSerializer(StatState::class)
    val spec = MultiArmedSpec(nbrArms = 3, policy = BoltzmannSpec())
    val live = spec.materialize(Random(1))
    repeat(100) {
        val arm = live.choose()
        live.update(arm, if (arm == 2) 1.0 else 0.0)
    }
    val saved = format.encodeToString(stateSerializer, live.exportState())

    // The temperature keeps cooling from round 100; exploration draws from the new source.
    val restored = spec.materialize(Random(2))
    restored.restoreState(format.decodeFromString(stateSerializer, saved))
    println(restored.snapshot() == live.snapshot()) // true
}
