package com.eignex.kumulant.core

import com.eignex.kumulant.bandit.Bandit
import com.eignex.kumulant.bandit.ContextualBandit
import com.eignex.kumulant.bandit.Snapshotable
import com.eignex.kumulant.bandit.TrackedContextualBandit
import com.eignex.kumulant.bandit.TrackedUnivariateBandit
import com.eignex.kumulant.bandit.UnivariateBandit
import com.eignex.kumulant.bandit.contextual.ContextualBanditSpec
import com.eignex.kumulant.bandit.contextual.RegressionContextualSpec
import com.eignex.kumulant.bandit.contextual.TrackedContextualSpec
import com.eignex.kumulant.bandit.materialize
import com.eignex.kumulant.bandit.univariate.BernoulliArm
import com.eignex.kumulant.bandit.univariate.BetaPosterior
import com.eignex.kumulant.bandit.univariate.BoltzmannSpec
import com.eignex.kumulant.bandit.univariate.CompositeArm
import com.eignex.kumulant.bandit.univariate.CompositePosterior
import com.eignex.kumulant.bandit.univariate.CompositeSubArm
import com.eignex.kumulant.bandit.univariate.EpsilonGreedySpec
import com.eignex.kumulant.bandit.univariate.Exp3Spec
import com.eignex.kumulant.bandit.univariate.ExponentialGammaPosterior
import com.eignex.kumulant.bandit.univariate.KlUcbSpec
import com.eignex.kumulant.bandit.univariate.LogNormalArm
import com.eignex.kumulant.bandit.univariate.LogNormalGammaPosterior
import com.eignex.kumulant.bandit.univariate.MeanArm
import com.eignex.kumulant.bandit.univariate.MossSpec
import com.eignex.kumulant.bandit.univariate.MultiArmedSpec
import com.eignex.kumulant.bandit.univariate.NormalArm
import com.eignex.kumulant.bandit.univariate.NormalGammaPosterior
import com.eignex.kumulant.bandit.univariate.PoissonGammaPosterior
import com.eignex.kumulant.bandit.univariate.RouletteWheelSpec
import com.eignex.kumulant.bandit.univariate.ThompsonSamplingSpec
import com.eignex.kumulant.bandit.univariate.TopTwoThompsonSpec
import com.eignex.kumulant.bandit.univariate.TrackedUnivariateSpec
import com.eignex.kumulant.bandit.univariate.Ucb1Spec
import com.eignex.kumulant.bandit.univariate.UcbVSpec
import com.eignex.kumulant.bandit.univariate.UnivariateBanditSpec
import com.eignex.kumulant.schema.expr.Const
import com.eignex.kumulant.schema.expr.IfExpr
import com.eignex.kumulant.schema.expr.Standardize
import com.eignex.kumulant.schema.expr.V
import com.eignex.kumulant.schema.expr.X
import com.eignex.kumulant.schema.expr.Y
import com.eignex.kumulant.schema.expr.gt
import com.eignex.kumulant.schema.expr.minus
import com.eignex.kumulant.schema.expr.plus
import com.eignex.kumulant.schema.expr.times
import com.eignex.kumulant.schema.expr.vectorOf
import com.eignex.kumulant.schema.ops.asDiscrete
import com.eignex.kumulant.schema.ops.asPaired
import com.eignex.kumulant.schema.ops.asSeries
import com.eignex.kumulant.schema.ops.atIndex
import com.eignex.kumulant.schema.ops.band
import com.eignex.kumulant.schema.ops.covariance
import com.eignex.kumulant.schema.ops.derivative
import com.eignex.kumulant.schema.ops.diff
import com.eignex.kumulant.schema.ops.filter
import com.eignex.kumulant.schema.ops.foldPaired
import com.eignex.kumulant.schema.ops.foldRegression
import com.eignex.kumulant.schema.ops.foldVector
import com.eignex.kumulant.schema.ops.hysteresis
import com.eignex.kumulant.schema.ops.lag
import com.eignex.kumulant.schema.ops.medianAbsoluteDeviation
import com.eignex.kumulant.schema.ops.minMaxScaleFeatures
import com.eignex.kumulant.schema.ops.named
import com.eignex.kumulant.schema.ops.resampleByTime
import com.eignex.kumulant.schema.ops.sample
import com.eignex.kumulant.schema.ops.standardScaleFeatures
import com.eignex.kumulant.schema.ops.throttle
import com.eignex.kumulant.schema.ops.transform
import com.eignex.kumulant.schema.ops.transformElement
import com.eignex.kumulant.schema.ops.transformPair
import com.eignex.kumulant.schema.ops.transformVector
import com.eignex.kumulant.schema.ops.transformX
import com.eignex.kumulant.schema.ops.transformY
import com.eignex.kumulant.schema.ops.vectorized
import com.eignex.kumulant.schema.ops.weightBy
import com.eignex.kumulant.schema.ops.windowed
import com.eignex.kumulant.schema.ops.withFeedback
import com.eignex.kumulant.schema.ops.withFixedX
import com.eignex.kumulant.schema.ops.withFixedY
import com.eignex.kumulant.schema.ops.withTimeAsX
import com.eignex.kumulant.schema.ops.withTimeAsY
import com.eignex.kumulant.schema.ops.withValue
import com.eignex.kumulant.schema.ops.withWeight
import com.eignex.kumulant.schema.optimizer.Adam
import com.eignex.kumulant.schema.optimizer.Sgd
import com.eignex.kumulant.schema.runtime.materialize
import com.eignex.kumulant.schema.serialization.ArmSerializer
import com.eignex.kumulant.schema.serialization.BanditPolicySpecSerializer
import com.eignex.kumulant.schema.serialization.CanonicalRegressionPosteriorSerializer
import com.eignex.kumulant.schema.serialization.ContextualBanditSpecSerializer
import com.eignex.kumulant.schema.serialization.PosteriorSerializer
import com.eignex.kumulant.schema.serialization.UnivariateBanditSpecSerializer
import com.eignex.kumulant.schema.serialization.statSerializers
import com.eignex.kumulant.schema.spec.Accuracy
import com.eignex.kumulant.schema.spec.Adwin
import com.eignex.kumulant.schema.spec.ArgMax
import com.eignex.kumulant.schema.spec.ArgMin
import com.eignex.kumulant.schema.spec.Auc
import com.eignex.kumulant.schema.spec.BayesianRegression
import com.eignex.kumulant.schema.spec.BernoulliSum
import com.eignex.kumulant.schema.spec.BloomFilter
import com.eignex.kumulant.schema.spec.BucketHistogram
import com.eignex.kumulant.schema.spec.ClassCounts
import com.eignex.kumulant.schema.spec.ConfusionMatrix
import com.eignex.kumulant.schema.spec.Count
import com.eignex.kumulant.schema.spec.CountMinSketch
import com.eignex.kumulant.schema.spec.CounterRate
import com.eignex.kumulant.schema.spec.Covariance
import com.eignex.kumulant.schema.spec.Crossing
import com.eignex.kumulant.schema.spec.Cusum
import com.eignex.kumulant.schema.spec.DDSketch
import com.eignex.kumulant.schema.spec.DecayingMean
import com.eignex.kumulant.schema.spec.DecayingSum
import com.eignex.kumulant.schema.spec.DecayingVariance
import com.eignex.kumulant.schema.spec.DecisionTreeClassifier
import com.eignex.kumulant.schema.spec.DecisionTreeRegression
import com.eignex.kumulant.schema.spec.DiagonalRegression
import com.eignex.kumulant.schema.spec.DiscreteGroupStatSpec
import com.eignex.kumulant.schema.spec.DiscreteStatSpec
import com.eignex.kumulant.schema.spec.EwmaMean
import com.eignex.kumulant.schema.spec.EwmaVariance
import com.eignex.kumulant.schema.spec.ExponentialSmoothing
import com.eignex.kumulant.schema.spec.FrugalMad
import com.eignex.kumulant.schema.spec.FrugalQuantile
import com.eignex.kumulant.schema.spec.GaussianNaiveBayes
import com.eignex.kumulant.schema.spec.GroupStatSpec
import com.eignex.kumulant.schema.spec.HyperLogLog
import com.eignex.kumulant.schema.spec.Mad
import com.eignex.kumulant.schema.spec.Max
import com.eignex.kumulant.schema.spec.Mean
import com.eignex.kumulant.schema.spec.Min
import com.eignex.kumulant.schema.spec.Moments
import com.eignex.kumulant.schema.spec.PageHinkley
import com.eignex.kumulant.schema.spec.PairedGroupStatSpec
import com.eignex.kumulant.schema.spec.PairedStatSpec
import com.eignex.kumulant.schema.spec.PairedSum
import com.eignex.kumulant.schema.spec.PitHistogram
import com.eignex.kumulant.schema.spec.RandomForestClassifier
import com.eignex.kumulant.schema.spec.RandomForestRegression
import com.eignex.kumulant.schema.spec.Range
import com.eignex.kumulant.schema.spec.Rate
import com.eignex.kumulant.schema.spec.Recency
import com.eignex.kumulant.schema.spec.RegressionGroupStatSpec
import com.eignex.kumulant.schema.spec.RegressionStatSpec
import com.eignex.kumulant.schema.spec.Reliability
import com.eignex.kumulant.schema.spec.ReservoirHistogram
import com.eignex.kumulant.schema.spec.RunLength
import com.eignex.kumulant.schema.spec.SeriesStatSpec
import com.eignex.kumulant.schema.spec.SoftmaxRegression
import com.eignex.kumulant.schema.spec.SpaceSaving
import com.eignex.kumulant.schema.spec.StatSpec
import com.eignex.kumulant.schema.spec.StochasticRegression
import com.eignex.kumulant.schema.spec.Sum
import com.eignex.kumulant.schema.spec.Summary
import com.eignex.kumulant.schema.spec.TDigest
import com.eignex.kumulant.schema.spec.UnivariateRegression
import com.eignex.kumulant.schema.spec.Variance
import com.eignex.kumulant.schema.spec.VectorGroupStatSpec
import com.eignex.kumulant.schema.spec.VectorStatSpec
import com.eignex.kumulant.schema.statStateModule
import com.eignex.kumulant.stat.regression.glm.ConstantRate
import com.eignex.kumulant.stat.regression.glm.FactorisedGaussian
import com.eignex.kumulant.stat.regression.glm.LinUcb
import com.eignex.kumulant.stat.regression.glm.MultivariateGaussian
import com.eignex.kumulant.stat.regression.glm.Penalty
import com.eignex.kumulant.stat.regression.glm.PointPosterior
import com.eignex.kumulant.stat.regression.tree.ClassificationTreeConfig
import com.eignex.kumulant.stat.regression.tree.MeanTreePosterior
import com.eignex.kumulant.stat.regression.tree.RegressionTreeConfig
import com.eignex.kumulant.stat.regression.tree.ThompsonTreePosterior
import com.eignex.kumulant.stat.regression.tree.ThresholdSplit
import com.eignex.kumulant.stat.regression.tree.UcbTreePosterior
import com.eignex.util.linalg.DenseVector
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.PolymorphicSerializer
import kotlinx.serialization.cbor.Cbor
import kotlinx.serialization.json.Json
import kotlin.math.abs
import kotlin.random.Random
import kotlin.reflect.KClass
import kotlin.test.Test
import kotlin.test.assertEquals

private val number = Regex("""-?\d+(\.\d+)?([eE][-+]?\d+)?|NaN|-?Infinity""")

// Equal up to floating-point rounding: the text around numbers matches exactly, as do integers, and
// decimals agree to a relative 1e-9 (absolute near zero).
internal fun sameWithin(left: String, right: String): Boolean {
    if (left.replace(number, "#") != right.replace(number, "#")) return false
    return number.findAll(left).zip(number.findAll(right)).all { (a, b) ->
        val x = a.value
        val y = b.value
        if (x == y) return@all true
        val decimal = x.any { it == '.' || it == 'e' || it == 'E' } || y.any { it == '.' || it == 'e' || it == 'E' }
        val dx = x.toDoubleOrNull()
        val dy = y.toDoubleOrNull()
        decimal && dx != null && dy != null && dx.isFinite() && dy.isFinite() &&
            abs(dx - dy) <= TOLERANCE * maxOf(1.0, abs(dx), abs(dy))
    }
}

private const val TOLERANCE = 1e-9

@OptIn(ExperimentalSerializationApi::class)
class RestorableTest {

    private val naiveBayes = GaussianNaiveBayes(featureSize = FEATURES, numClasses = 3)
    private val pairedSample = PairedSum.sample(0.5, seed = 3L)
    private val vectorSample = Moments.vectorized(3).sample(0.5, seed = 3L)
    private val discreteSample = HyperLogLog(precision = 6).sample(0.5, seed = 3L)
    private val regressionSample = naiveBayes.sample(0.5, seed = 3L)

    private val splits = List(FEATURES * 3) { ThresholdSplit(it / 3, listOf(0.0, 1.0, 2.5)[it % 3]) }
    private val regressionTree = RegressionTreeConfig(splitPeriod = 20, tau = 0.2)
    private val classificationTree = ClassificationTreeConfig(splitPeriod = 20, tau = 0.2)
    private val forestRegression = RandomForestRegression(FEATURES, splits, nbrTrees = 3, config = regressionTree)
    private val forestClassifier =
        RandomForestClassifier(FEATURES, 3, splits, nbrTrees = 3, config = classificationTree)

    private val seriesSpecs: List<Pair<String, SeriesStatSpec<*>>> = listOf(
        "Sum" to Sum,
        "Count" to Count,
        "Mean" to Mean,
        "Min" to Min,
        "Max" to Max,
        "ArgMin" to ArgMin,
        "ArgMax" to ArgMax,
        "Range" to Range,
        "RunLength" to RunLength,
        "Recency" to Recency,
        "Crossing" to Crossing(level = 1.0),
        "Cusum" to Cusum(),
        "PageHinkley" to PageHinkley(),
        "Moments" to Moments,
        "Variance" to Variance,
        "Summary" to Summary,
        "BernoulliSum" to BernoulliSum,
        "ClassCounts" to ClassCounts(numClasses = 3),
    )

    private val estimatorSpecs: List<Pair<String, SeriesStatSpec<*>>> = listOf(
        "FrugalMad" to FrugalMad(),
        "Rate" to Rate,
        "EwmaMean" to EwmaMean(alpha = 0.05),
        "EwmaVariance" to EwmaVariance(alpha = 0.05),
        "CounterRate" to CounterRate(),
        "DecayingSum" to DecayingSum(halfLifeMillis = 30_000L),
        "DecayingMean" to DecayingMean(halfLifeMillis = 30_000L),
        "DecayingVariance" to DecayingVariance(halfLifeMillis = 30_000L),
        "Adwin" to Adwin(),
        "ReservoirHistogram" to ReservoirHistogram(capacity = 16, seed = 5L),
        "ExponentialSmoothing" to ExponentialSmoothing(alpha = 0.2, beta = 0.1, phi = 0.9, period = 4, gamma = 0.1),
        "BucketHistogram" to BucketHistogram(edges = listOf(0.0, 1.0, 2.5)),
        "PitHistogram" to PitHistogram(numBins = 8),
        "FrugalQuantile" to FrugalQuantile(q = 0.5),
        "DDSketch" to DDSketch(),
        "TDigest" to TDigest(compression = 20.0),
        "Mad" to Mad(compression = 20.0),
    )

    private val seriesOperationSpecs: List<Pair<String, SeriesStatSpec<*>>> = listOf(
        "Band" to Moments.band(2.0),
        "Transform" to Sum.transform(X * 2.0),
        "Filter" to Mean.filter(X gt 0.5),
        "WithWeight" to Moments.withWeight(2.0),
        "WeightBy" to Mean.weightBy(X * X),
        "WithFixedX" to PairedSum.withFixedX(1.0),
        "Feedback" to Moments.withFeedback(Moments, Standardize),
        "AsSeries" to HyperLogLog(precision = 6).asSeries(),
        "Throttle" to Moments.throttle(3),
        "Sample" to Moments.sample(0.5, seed = 3L),
        "Hysteresis" to Mean.hysteresis(0.0, 2.0),
        "Derivative" to Moments.derivative(),
        "Lag" to Moments.lag(3),
        "Diff" to Moments.diff(),
        "Windowed" to Moments.windowed(WINDOW_MILLIS, 4),
        "WindowedInside" to Moments.lag(2).windowed(WINDOW_MILLIS, 4),
        "ResampleByTime" to Moments.resampleByTime(bucketMillis = 2_000L),
        "Project" to TDigest(compression = 20.0).medianAbsoluteDeviation(),
        "WithFixedY" to PairedSum.withFixedY(1.0),
        "WithTimeAsX" to UnivariateRegression().withTimeAsX(),
        "WithTimeAsY" to UnivariateRegression().withTimeAsY(),
        "Group" to GroupStatSpec(mapOf("sum" to Sum, "moments" to Moments, "range" to Range)),
    )

    private val pairedSpecs: List<Pair<String, PairedStatSpec<*>>> = listOf(
        "PairedSum" to PairedSum,
        "UnivariateRegression" to UnivariateRegression(),
        "Covariance" to Covariance,
        "Auc" to Auc(),
        "ConfusionMatrix" to ConfusionMatrix(numClasses = 3),
        "Reliability" to Reliability(numBins = 8),
        "Accuracy" to Accuracy(numClasses = 3),
        "FoldPaired" to Moments.foldPaired(X - Y),
        "Feedback" to PairedSum.withFeedback(Moments, Moments, Standardize),
        "Throttle" to UnivariateRegression().throttle(3),
        "Windowed" to Auc(numBins = 16).windowed(WINDOW_MILLIS, 4),
        "Project" to UnivariateRegression().covariance(),
        "AsPaired" to BayesianRegression(featureSize = 2).asPaired(vectorOf(X, X * X)),
        "WithWeight" to PairedSum.withWeight(2.0),
        "TransformPair" to PairedSum.transformPair(X * 2.0, Y - 1.0),
        "Filter" to PairedSum.filter(X gt 0.5),
        "WeightBy" to PairedSum.weightBy(X * X),
        "Sample" to pairedSample,
        "Group" to PairedGroupStatSpec(mapOf("sum" to PairedSum, "auc" to Auc(numBins = 16))),
    )

    private val vectorSpecs: List<Pair<String, VectorStatSpec<*>>> = listOf(
        "Vectorized" to Moments.vectorized(3),
        "AtIndex" to Mean.atIndex(1),
        "Feedback" to Sum.vectorized(3).withFeedback(Moments.vectorized(3), Standardize),
        "Throttle" to Sum.vectorized(3).throttle(3),
        "Windowed" to Moments.vectorized(3).windowed(WINDOW_MILLIS, 4),
        "Named" to Sum.vectorized(3).named("sums"),
        "WithWeight" to Moments.vectorized(3).withWeight(2.0),
        "TransformElement" to Moments.vectorized(3).transformElement(X * 2.0),
        "Filter" to Moments.vectorized(3).filter(V(0) gt 0.5),
        "FoldVectorPaired" to UnivariateRegression().foldVector(V(0), V(1)),
        "TransformVector" to Moments.vectorized(3).transformVector(vectorOf(V(2), V(0) * V(1), V(1))),
        "WeightBy" to Moments.vectorized(3).weightBy(V(0) * V(0)),
        "StandardScale" to Moments.vectorized(3).standardScaleFeatures(3),
        "Sample" to vectorSample,
        "Group" to VectorGroupStatSpec(mapOf("sums" to Sum.vectorized(3), "max" to Max.atIndex(2))),
    )

    private val discreteSpecs: List<Pair<String, DiscreteStatSpec<*>>> = listOf(
        "HyperLogLog" to HyperLogLog(precision = 8),
        "BloomFilter" to BloomFilter(bits = 1024, hashes = 3),
        "CountMinSketch" to CountMinSketch(depth = 3, width = 64),
        "SpaceSaving" to SpaceSaving(capacity = 8),
        "Throttle" to HyperLogLog(precision = 6).throttle(3),
        "Windowed" to CountMinSketch(depth = 2, width = 16).windowed(WINDOW_MILLIS, 4),
        "Named" to HyperLogLog(precision = 6).named("distinct"),
        "WithWeight" to CountMinSketch(depth = 2, width = 16).withWeight(2.0),
        "WithValue" to CountMinSketch(depth = 2, width = 16).withValue(3L),
        "AsDiscrete" to Moments.asDiscrete(),
        "Transform" to Moments.asDiscrete().transform(X * 2.0),
        "Filter" to CountMinSketch(depth = 2, width = 16).filter(X gt 50.0),
        "WeightBy" to Moments.asDiscrete().weightBy(X),
        "Sample" to discreteSample,
        "Group" to DiscreteGroupStatSpec(
            mapOf("hll" to HyperLogLog(precision = 6), "bloom" to BloomFilter(bits = 256)),
        ),
    )

    private val regressionSpecs: List<Pair<String, RegressionStatSpec<*>>> = listOf(
        "GaussianNaiveBayes" to GaussianNaiveBayes(featureSize = FEATURES, numClasses = 3),
        "Throttle" to GaussianNaiveBayes(featureSize = FEATURES, numClasses = 3).throttle(3),
        "BayesianRegression" to BayesianRegression(featureSize = FEATURES),
        "DiagonalRegression" to DiagonalRegression(featureSize = FEATURES),
        "StochasticRegression" to StochasticRegression(featureSize = FEATURES, optimizer = Sgd(ConstantRate(0.01))),
        "StochasticAdam" to StochasticRegression(featureSize = FEATURES, optimizer = Adam(ConstantRate(0.01))),
        "StochasticL1" to StochasticRegression(
            featureSize = FEATURES,
            optimizer = Sgd(ConstantRate(0.01)),
            penalty = Penalty.L1(0.01),
        ),
        "StochasticL2" to StochasticRegression(
            featureSize = FEATURES,
            optimizer = Sgd(ConstantRate(0.01)),
            penalty = Penalty.L2(0.01),
        ),
        "SoftmaxRegression" to SoftmaxRegression(featureSize = FEATURES, numClasses = 3, optimizer = Adam()),
    )

    private val treeSpecs: List<Pair<String, RegressionStatSpec<*>>> = listOf(
        "DecisionTreeRegression" to DecisionTreeRegression(FEATURES, splits, regressionTree),
        "DecisionTreeClassifier" to DecisionTreeClassifier(FEATURES, 3, splits, classificationTree),
        "RandomForestRegression" to forestRegression,
        "RandomForestClassifier" to forestClassifier,
    )

    private val regressionOperationSpecs: List<Pair<String, RegressionStatSpec<*>>> = listOf(
        "Named" to BayesianRegression(featureSize = FEATURES).named("model"),
        "Group" to RegressionGroupStatSpec(mapOf("nb" to naiveBayes, "linear" to DiagonalRegression(FEATURES))),
        "Feedback" to BayesianRegression(featureSize = FEATURES)
            .withFeedback(Moments.vectorized(FEATURES), Standardize),
        "StandardScaler" to StochasticRegression(featureSize = FEATURES).standardScaleFeatures(),
        "MinMaxScaler" to naiveBayes.minMaxScaleFeatures(),
        "Filter" to naiveBayes.filter(Y gt 0.5),
        "TransformY" to BayesianRegression(featureSize = FEATURES).transformY(Y * 2.0),
        "TransformX" to BayesianRegression(featureSize = 2).transformX(vectorOf(V(0), V(1) * V(2)), FEATURES),
        "WithWeight" to naiveBayes.withWeight(2.0),
        "WeightBy" to naiveBayes.weightBy(Y + 1.0),
        "Sample" to regressionSample,
        "FoldRegression" to Moments.foldRegression(FEATURES, V(0) - Y),
    )

    private val json = Json {
        serializersModule = statStateModule
        allowSpecialFloatingPointValues = true
    }
    private val cbor = Cbor { serializersModule = statStateModule }
    private val stateSerializer = PolymorphicSerializer(StatState::class)

    private fun throughJson(state: StatState): StatState =
        json.decodeFromString(stateSerializer, json.encodeToString(stateSerializer, state))

    private fun throughCbor(state: StatState): StatState =
        cbor.decodeFromByteArray(stateSerializer, cbor.encodeToByteArray(stateSerializer, state))

    private fun nextValue(random: Random): Double = when (random.nextInt(4)) {
        0 -> random.nextInt(0, 3).toDouble()
        1 -> 0.0
        else -> random.nextDouble(-2.0, 5.0)
    }

    private fun nextWeight(random: Random): Double = if (random.nextInt(5) == 0) random.nextDouble(0.1, 3.0) else 1.0

    private fun stateText(stat: Stat<*>): String = json.encodeToString(stateSerializer, stat.exportState())

    // Drives the original and the restored copy with the same continuation, comparing reads within a
    // relative tolerance. Each spec runs unsynchronized through a text format and under one of the
    // concurrent modes, rotating with its position, through a binary format. A randomized stat draws a
    // fresh stream after restore, so it is compared only right after the restore and then kept running.
    private fun <S : Stat<*>> restoreViolations(
        name: String,
        position: Int,
        randomized: Boolean,
        build: (Concurrency) -> S,
        feed: S.(Random, Long) -> Unit,
    ): List<String> {
        val violations = mutableListOf<String>()
        val concurrent = Concurrency.entries - Concurrency.None
        val runs = listOf(
            Triple(Concurrency.None, "json", ::throughJson),
            Triple(concurrent[position % concurrent.size], "cbor", ::throughCbor),
        )
        for ((concurrency, format, transfer) in runs) {
            val label = "$name/$concurrency/$format"
            val original = build(concurrency)
            val prefix = Random(7)
            var time = 1_000_000_000L
            repeat(PREFIX) {
                time += prefix.nextLong(1L, 1_000_000_000L)
                original.feed(prefix, time)
            }
            val restored = build(concurrency)
            restored.restoreState(transfer(original.exportState()))
            if (!sameWithin(original.read(time).toString(), restored.read(time).toString())) {
                violations += "$label read diverged on restore"
                continue
            }
            val left = Random(11)
            val right = Random(11)
            for (step in 1..CONTINUATION) {
                time += left.nextLong(1L, 1_000_000_000L)
                right.nextLong(1L, 1_000_000_000L)
                original.feed(left, time)
                restored.feed(right, time)
                if (randomized || step % READ_EVERY != 0) continue
                if (!sameWithin(original.read(time).toString(), restored.read(time).toString())) {
                    violations += "$label read diverged at step $step"
                    break
                }
            }
            if (!randomized && !sameWithin(stateText(original), stateText(restored))) {
                violations += "$label state diverged"
            }
        }
        return violations
    }

    private fun seriesViolations(specs: List<Pair<String, SeriesStatSpec<*>>>): List<String> =
        specs.flatMapIndexed { position, (name, spec) ->
            restoreViolations(name, position, spec in randomized, { spec.materialize(it) }) { random, time ->
                update(nextValue(random), time, nextWeight(random))
            }
        }

    private fun regressionViolations(specs: List<Pair<String, RegressionStatSpec<*>>>): List<String> =
        specs.flatMapIndexed { position, (name, spec) ->
            restoreViolations(name, position, spec in randomized, { spec.materialize(it) }) { random, time ->
                val x = DoubleArray(FEATURES) { nextValue(random) }
                val label = (if (x[0] > 1.0) 2 else if (x[1] > 0.0) 1 else 0).toDouble()
                update(DenseVector.wrap(x), label, time, nextWeight(random))
            }
        }

    @Test
    fun `restored series stats continue like the original`() {
        assertEquals(emptyList(), seriesViolations(seriesSpecs))
    }

    @Test
    fun `restored estimators and sketches continue like the original`() {
        assertEquals(emptyList(), seriesViolations(estimatorSpecs))
    }

    @Test
    fun `restored series operations continue like the original`() {
        assertEquals(emptyList(), seriesViolations(seriesOperationSpecs))
    }

    @Test
    fun `restored paired stats continue like the original`() {
        val violations = pairedSpecs.flatMapIndexed { position, (name, spec) ->
            restoreViolations(name, position, spec in randomized, { spec.materialize(it) }) { random, time ->
                val x = if (random.nextBoolean()) random.nextInt(0, 3).toDouble() else random.nextDouble()
                update(x, random.nextInt(0, 3).toDouble(), time, nextWeight(random))
            }
        }

        assertEquals(emptyList(), violations)
    }

    @Test
    fun `restored vector stats continue like the original`() {
        val violations = vectorSpecs.flatMapIndexed { position, (name, spec) ->
            restoreViolations(name, position, spec in randomized, { spec.materialize(it) }) { random, time ->
                update(DoubleArray(3) { nextValue(random) }, time, nextWeight(random))
            }
        }

        assertEquals(emptyList(), violations)
    }

    @Test
    fun `restored discrete stats continue like the original`() {
        val violations = discreteSpecs.flatMapIndexed { position, (name, spec) ->
            restoreViolations(name, position, spec in randomized, { spec.materialize(it) }) { random, time ->
                update(random.nextLong(0L, 200L), time, nextWeight(random))
            }
        }

        assertEquals(emptyList(), violations)
    }

    @Test
    fun `restored regression models continue like the original`() {
        assertEquals(emptyList(), regressionViolations(regressionSpecs))
    }

    @Test
    fun `restored trees and forests continue like the original`() {
        assertEquals(emptyList(), regressionViolations(treeSpecs))
    }

    @Test
    fun `restored regression operations continue like the original`() {
        assertEquals(emptyList(), regressionViolations(regressionOperationSpecs))
    }

    @Test
    fun `every spec the schema can materialize is covered`() {
        val swept = (
            seriesSpecs + estimatorSpecs + seriesOperationSpecs + pairedSpecs + vectorSpecs + discreteSpecs +
                regressionSpecs + treeSpecs + regressionOperationSpecs
            )
            .map { (_, spec) -> spec::class }
            .toSet()

        val missing = statSerializers.flatMap { it.nodes }.map { it.type }.filterNot { it in swept }

        assertEquals(emptyList(), missing.map { it.simpleName })
    }

    private fun fedSeries(spec: SeriesStatSpec<*>, scale: Double): Stat<*> = spec.materialize().apply {
        for (x in doubleArrayOf(0.5, 3.0, 1.5)) update(x * scale, 0L)
    }

    private fun fedVector(spec: VectorStatSpec<*>, dimensions: Int): Stat<*> = spec.materialize().apply {
        for (x in doubleArrayOf(0.5, 3.0, 1.5)) update(DoubleArray(dimensions) { x }, 0L)
    }

    @Test
    fun `a mismatched state is rejected without changing the target`() {
        val mismatches: List<Triple<String, Stat<*>, Stat<*>>> = listOf(
            Triple("stat type", fedSeries(Min, 2.0), fedSeries(Max, 1.0)),
            Triple("configuration", fedSeries(Crossing(level = 1.0), 2.0), fedSeries(Crossing(level = 2.0), 1.0)),
            Triple(
                "group entry type",
                fedSeries(GroupStatSpec(mapOf("a" to Sum, "b" to Min)), 2.0),
                fedSeries(GroupStatSpec(mapOf("a" to Sum, "b" to Mean)), 1.0),
            ),
            Triple(
                "group entries",
                fedSeries(GroupStatSpec(mapOf("a" to Sum)), 2.0),
                fedSeries(GroupStatSpec(mapOf("a" to Sum, "b" to Sum)), 1.0),
            ),
            Triple("throttle phase", fedSeries(Sum.throttle(5), 1.0), fedSeries(Sum.throttle(2), 1.0)),
            Triple(
                "window slice type",
                fedSeries(Mean.windowed(WINDOW_MILLIS, 4), 2.0),
                fedSeries(Sum.windowed(WINDOW_MILLIS, 4), 1.0),
            ),
            Triple(
                "vector width",
                fedVector(Sum.vectorized(2), 2),
                fedVector(Sum.vectorized(3), 3),
            ),
        )
        val violations = mutableListOf<String>()
        for ((name, source, target) in mismatches) {
            val before = target.read(0L)

            val rejected = runCatching { target.restoreState(source.exportState()) }.exceptionOrNull()

            if (rejected !is IllegalArgumentException) violations += "$name was not rejected: $rejected"
            if (target.read(0L) != before) violations += "$name changed the target"
        }

        assertEquals(emptyList(), violations)
    }

    private val univariateBanditSpecs: List<Pair<String, UnivariateBanditSpec>> = listOf(
        "UCB1" to MultiArmedSpec(ARMS, Ucb1Spec()),
        "KlUcb" to MultiArmedSpec(ARMS, KlUcbSpec()),
        "Moss" to MultiArmedSpec(ARMS, MossSpec()),
        "UcbV" to MultiArmedSpec(ARMS, UcbVSpec()),
        "Greedy" to MultiArmedSpec(ARMS, EpsilonGreedySpec(epsilon = 0.0)),
        "AnnealedEpsilonGreedy" to MultiArmedSpec(ARMS, EpsilonGreedySpec(epsilon = 2.0, decay = 0.5)),
        "Boltzmann" to MultiArmedSpec(ARMS, BoltzmannSpec(initialTau = 2.0, decay = 1.0)),
        "BetaBernoulliTS" to MultiArmedSpec(ARMS, ThompsonSamplingSpec(BernoulliArm(), BetaPosterior)),
        "PoissonTS" to MultiArmedSpec(ARMS, ThompsonSamplingSpec(MeanArm(), PoissonGammaPosterior)),
        "ExponentialTS" to MultiArmedSpec(ARMS, ThompsonSamplingSpec(MeanArm(), ExponentialGammaPosterior)),
        "NormalTS" to MultiArmedSpec(ARMS, ThompsonSamplingSpec(NormalArm(), NormalGammaPosterior)),
        "LogNormalTS" to MultiArmedSpec(ARMS, ThompsonSamplingSpec(LogNormalArm(), LogNormalGammaPosterior)),
        "CompositeTS" to MultiArmedSpec(
            ARMS,
            ThompsonSamplingSpec(
                CompositeArm(
                    listOf(
                        CompositeSubArm(BernoulliArm(), valueExpr = IfExpr(X gt 0.5, Const(1.0), Const(0.0))),
                        CompositeSubArm(LogNormalArm(), filter = X gt 0.5),
                    ),
                ),
                CompositePosterior(listOf(BetaPosterior, LogNormalGammaPosterior), V(0) * V(1)),
            ),
        ),
        "RouletteWheel" to RouletteWheelSpec(ARMS, segmentLength = 7),
        "Exp3" to Exp3Spec(ARMS),
        "TopTwoThompson" to TopTwoThompsonSpec(ARMS, ThompsonSamplingSpec(NormalArm(), NormalGammaPosterior)),
        "Tracked" to TrackedUnivariateSpec(
            MultiArmedSpec(ARMS, BoltzmannSpec()),
            chooseTemplate = ClassCounts(numClasses = ARMS),
            updateArmRewardTemplate = UnivariateRegression(),
        ),
        "TrackedPartially" to TrackedUnivariateSpec(Exp3Spec(ARMS), updateArmRewardTemplate = PairedSum),
    )

    private val contextualBanditSpecs: List<Pair<String, ContextualBanditSpec>> = listOf(
        "LinUcb" to RegressionContextualSpec(ARMS, BayesianRegression(FEATURES), LinUcb),
        "LinearThompson" to RegressionContextualSpec(ARMS, BayesianRegression(FEATURES), MultivariateGaussian),
        "FactorisedThompson" to RegressionContextualSpec(ARMS, DiagonalRegression(FEATURES), FactorisedGaussian),
        "GreedySgd" to RegressionContextualSpec(
            ARMS,
            StochasticRegression(FEATURES, optimizer = Adam(ConstantRate(0.05))),
            PointPosterior,
        ),
        "Pooled" to RegressionContextualSpec(
            ARMS,
            BayesianRegression(FEATURES),
            LinUcb,
            globalRegression = BayesianRegression(FEATURES),
        ),
        "MeanTree" to RegressionContextualSpec(
            ARMS,
            DecisionTreeRegression(FEATURES, splits, regressionTree),
            MeanTreePosterior,
        ),
        "UcbTree" to RegressionContextualSpec(
            ARMS,
            DecisionTreeRegression(FEATURES, splits, regressionTree),
            UcbTreePosterior(),
        ),
        "ThompsonTree" to RegressionContextualSpec(
            ARMS,
            DecisionTreeRegression(FEATURES, splits, regressionTree),
            ThompsonTreePosterior(),
        ),
        "Forest" to RegressionContextualSpec(ARMS, forestRegression, UcbTreePosterior()),
        "Tracked" to TrackedContextualSpec(
            RegressionContextualSpec(ARMS, DiagonalRegression(FEATURES), FactorisedGaussian),
            contextFeatureSize = FEATURES,
            chooseTemplate = DiagonalRegression(FEATURES),
            updateJointTemplate = BayesianRegression(FEATURES + 1),
            updateMarginalTemplate = StochasticRegression(FEATURES),
            updateArmRewardTemplate = Covariance,
        ),
    )

    // Policies whose choice is a function of the state alone, so choices are compared too.
    private val deterministicBandits =
        setOf("UCB1", "KlUcb", "Moss", "UcbV", "Greedy", "LinUcb", "GreedySgd", "Pooled", "MeanTree", "UcbTree")

    // Bandits whose arm models draw their own random numbers, which a restore restarts.
    private val randomizedBandits = setOf("Forest")

    // A bandit's random source that the test can reseed, so the original and its restored copy draw the
    // same stream after the restore without the stream being part of the state.
    private class ReseedableRandom(seed: Int) : Random() {
        private var source = Random(seed)

        fun reseed(seed: Int) {
            source = Random(seed)
        }

        override fun nextBits(bitCount: Int): Int = source.nextBits(bitCount)
    }

    private fun nextReward(random: Random): Double = if (random.nextBoolean()) 1.0 else random.nextDouble(0.05, 1.0)

    private fun banditRead(bandit: Bandit): String = when (bandit) {
        is Snapshotable<*> -> bandit.snapshot().toString()

        is TrackedUnivariateBandit<*> ->
            listOf(banditRead(bandit.inner), bandit.chooseResult(), bandit.updateArmRewardResult()).toString()

        is TrackedContextualBandit<*> -> listOf(
            banditRead(bandit.inner),
            bandit.chooseResult(),
            bandit.updateJointResult(),
            bandit.updateMarginalResult(),
            bandit.updateArmRewardResult(),
        ).toString()

        else -> error("no read for ${bandit::class.simpleName}")
    }

    // One round: usually choose and reward the chosen arm, sometimes reward another arm, reward an arm
    // without choosing or choose without feedback. A feedback-only round rewards an arm without choosing.
    // The stream is drawn the same way whatever the bandit chooses, so two bandits fed from equal streams
    // receive equal inputs.
    private fun <B : Bandit> B.playRound(
        random: Random,
        feedbackOnly: Boolean,
        choose: B.() -> Int,
        reward: B.(Int, Double) -> Unit,
    ): Int? {
        val roll = if (feedbackOnly) 0 else random.nextInt(6)
        val chosen = if (roll == 0) null else choose()
        if (roll == 1) return chosen
        val arm = if (chosen == null || roll == 2) random.nextInt(ARMS) else chosen
        reward(arm, nextWeight(random))
        return chosen
    }

    private fun Bandit.playUnivariate(random: Random, feedbackOnly: Boolean = false): Int? {
        val bandit = this as UnivariateBandit
        return bandit.playRound(random, feedbackOnly, { choose() }) { arm, weight ->
            update(arm, nextReward(random), weight)
        }
    }

    private fun Bandit.playContextual(random: Random, feedbackOnly: Boolean = false): Int? {
        val bandit = this as ContextualBandit
        val x = DenseVector.wrap(DoubleArray(FEATURES) { nextValue(random) })
        return bandit.playRound(random, feedbackOnly, { choose(x) }) { arm, weight ->
            update(arm, x, 0.5 * x[arm % FEATURES] + nextReward(random), weight)
        }
    }

    // The bandit counterpart of restoreViolations. Both copies draw the same random stream after the
    // restore, so their states can be compared; choices are compared only where the state alone decides
    // them. The continuation opens with feedback-only rounds, so pulls chosen before the restore are
    // answered by the restored copy. A bandit whose arm models draw their own random numbers is compared
    // right after the restore.
    private fun banditViolations(
        name: String,
        position: Int,
        build: (Random, Concurrency) -> Bandit,
        play: Bandit.(Random, Boolean) -> Int?,
    ): List<String> {
        val violations = mutableListOf<String>()
        val concurrent = Concurrency.entries - Concurrency.None
        val runs = listOf(
            Triple(Concurrency.None, "json", ::throughJson),
            Triple(concurrent[position % concurrent.size], "cbor", ::throughCbor),
        )
        for ((concurrency, format, transfer) in runs) {
            val label = "$name/$concurrency/$format"
            val originalRandom = ReseedableRandom(3)
            val original = build(originalRandom, concurrency)
            val prefix = Random(7)
            repeat(PREFIX) { original.play(prefix, false) }
            val restoredRandom = ReseedableRandom(5)
            val restored = build(restoredRandom, concurrency)
            restored.restoreState(transfer(original.exportState()))
            if (!sameWithin(banditRead(original), banditRead(restored))) {
                violations += "$label read diverged on restore"
                continue
            }
            if (name in randomizedBandits) continue
            originalRandom.reseed(13)
            restoredRandom.reseed(13)
            val left = Random(11)
            val right = Random(11)
            for (step in 1..CONTINUATION) {
                val feedbackOnly = step <= FEEDBACK_ROUNDS
                val expected = original.play(left, feedbackOnly)
                val actual = restored.play(right, feedbackOnly)
                if (name in deterministicBandits && expected != actual) {
                    violations += "$label chose $actual instead of $expected at step $step"
                    break
                }
                if (step % READ_EVERY == 0 && !sameWithin(banditRead(original), banditRead(restored))) {
                    violations += "$label read diverged at step $step"
                    break
                }
            }
            val originalState = json.encodeToString(stateSerializer, original.exportState())
            if (!sameWithin(originalState, json.encodeToString(stateSerializer, restored.exportState()))) {
                violations += "$label state diverged"
            }
        }
        return violations
    }

    @Test
    fun `restored univariate bandits continue like the original`() {
        val violations = univariateBanditSpecs.flatMapIndexed { position, (name, spec) ->
            banditViolations(
                name,
                position,
                build = { random, concurrency -> spec.materialize(random, concurrency) },
                play = { random, feedbackOnly -> playUnivariate(random, feedbackOnly) },
            )
        }

        assertEquals(emptyList(), violations)
    }

    @Test
    fun `restored contextual bandits continue like the original`() {
        val violations = contextualBanditSpecs.flatMapIndexed { position, (name, spec) ->
            banditViolations(
                name,
                position,
                build = { random, concurrency -> spec.materialize(random, concurrency) },
                play = { random, feedbackOnly -> playContextual(random, feedbackOnly) },
            )
        }

        assertEquals(emptyList(), violations)
    }

    private fun sweptTypes(spec: Any): List<KClass<*>> = when (spec) {
        is MultiArmedSpec<*> -> listOf(spec::class) + sweptTypes(spec.policy)
        is TopTwoThompsonSpec<*> -> listOf(spec::class) + sweptTypes(spec.policy)
        is ThompsonSamplingSpec<*> -> listOf(spec::class, spec.arm::class, spec.posterior::class)
        is TrackedUnivariateSpec -> listOf(spec::class) + sweptTypes(spec.inner)
        is RegressionContextualSpec<*> -> listOf(spec::class, spec.posterior::class)
        is TrackedContextualSpec -> listOf(spec::class) + sweptTypes(spec.inner)
        else -> listOf(spec::class)
    }

    @Test
    fun `every bandit spec the schema can materialize is covered`() {
        val swept = (univariateBanditSpecs + contextualBanditSpecs).flatMap { (_, spec) -> sweptTypes(spec) }.toSet()
        val roots = listOf(
            UnivariateBanditSpecSerializer,
            ContextualBanditSpecSerializer,
            BanditPolicySpecSerializer,
            ArmSerializer,
            PosteriorSerializer,
            CanonicalRegressionPosteriorSerializer,
        )

        val missing = roots.flatMap { it.nodes }.map { it.type }.filterNot { it in swept }

        assertEquals(emptyList(), missing.map { it.simpleName })
    }

    private fun fedBandit(spec: UnivariateBanditSpec, rounds: Int): Bandit = spec.materialize(Random(1)).apply {
        val stream = Random(2)
        repeat(rounds) { playUnivariate(stream) }
    }

    private fun fedBandit(spec: ContextualBanditSpec, rounds: Int): Bandit = spec.materialize(Random(1)).apply {
        val stream = Random(2)
        repeat(rounds) { playContextual(stream) }
    }

    @Test
    fun `a mismatched bandit state is rejected without changing the target`() {
        val linear = RegressionContextualSpec(ARMS, BayesianRegression(FEATURES), LinUcb)
        val mismatches: List<Triple<String, Bandit, Bandit>> = listOf(
            Triple("bandit type", fedBandit(Exp3Spec(ARMS), 20), fedBandit(RouletteWheelSpec(ARMS), 5)),
            Triple(
                "arm count",
                fedBandit(MultiArmedSpec(ARMS + 1, Ucb1Spec()), 20),
                fedBandit(MultiArmedSpec(ARMS, Ucb1Spec()), 5),
            ),
            Triple(
                "arm accumulator",
                fedBandit(MultiArmedSpec(ARMS, Ucb1Spec()), 20),
                fedBandit(MultiArmedSpec(ARMS, BoltzmannSpec()), 5),
            ),
            Triple(
                "segment position",
                fedBandit(RouletteWheelSpec(ARMS, segmentLength = 50), 20),
                fedBandit(RouletteWheelSpec(ARMS, segmentLength = 5), 3),
            ),
            Triple(
                "arm model",
                fedBandit(RegressionContextualSpec(ARMS, DiagonalRegression(FEATURES), FactorisedGaussian), 20),
                fedBandit(linear, 5),
            ),
            Triple(
                "pooling",
                fedBandit(linear.copy(globalRegression = BayesianRegression(FEATURES)), 20),
                fedBandit(linear, 5),
            ),
            Triple(
                "tracker",
                fedBandit(TrackedUnivariateSpec(Exp3Spec(ARMS), chooseTemplate = Count), 20),
                fedBandit(TrackedUnivariateSpec(Exp3Spec(ARMS)), 5),
            ),
        )
        val violations = mutableListOf<String>()
        for ((name, source, target) in mismatches) {
            val before = json.encodeToString(stateSerializer, target.exportState())

            val rejected = runCatching { target.restoreState(source.exportState()) }.exceptionOrNull()

            if (rejected !is IllegalArgumentException) violations += "$name was not rejected: $rejected"
            if (json.encodeToString(stateSerializer, target.exportState()) != before) {
                violations += "$name changed the target"
            }
        }

        assertEquals(emptyList(), violations)
    }

    // Stats whose updates draw random numbers; a restore starts them on a fresh stream.
    private val randomized: Set<StatSpec> = setOf(
        Moments.sample(0.5, seed = 3L),
        ReservoirHistogram(capacity = 16, seed = 5L),
        forestRegression,
        forestClassifier,
        pairedSample,
        vectorSample,
        discreteSample,
        regressionSample,
    )

    private companion object {
        const val ARMS = 3
        const val FEATURES = 3
        const val WINDOW_MILLIS = 20_000L
        const val PREFIX = 150
        const val CONTINUATION = 150
        const val READ_EVERY = 50
        const val FEEDBACK_ROUNDS = 6
    }
}
