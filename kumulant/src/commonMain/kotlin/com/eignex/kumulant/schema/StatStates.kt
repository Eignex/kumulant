package com.eignex.kumulant.schema

import com.eignex.koblas.DenseVector
import com.eignex.koblas.Vector
import com.eignex.kumulant.bandit.TrackedContextualState
import com.eignex.kumulant.bandit.TrackedUnivariateState
import com.eignex.kumulant.bandit.contextual.RegressionContextualState
import com.eignex.kumulant.bandit.univariate.Exp3State
import com.eignex.kumulant.bandit.univariate.MultiArmedState
import com.eignex.kumulant.bandit.univariate.RouletteWheelState
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.StateList
import com.eignex.kumulant.operation.DerivativeState
import com.eignex.kumulant.operation.GateState
import com.eignex.kumulant.operation.HysteresisState
import com.eignex.kumulant.operation.LagState
import com.eignex.kumulant.operation.ResampleState
import com.eignex.kumulant.stat.calibration.ReliabilityResult
import com.eignex.kumulant.stat.cardinality.HyperLogLogResult
import com.eignex.kumulant.stat.change.AdwinState
import com.eignex.kumulant.stat.change.CusumResult
import com.eignex.kumulant.stat.change.PageHinkleyResult
import com.eignex.kumulant.stat.decay.DecayingSumResult
import com.eignex.kumulant.stat.decay.DecayingVarianceResult
import com.eignex.kumulant.stat.event.CrossingResult
import com.eignex.kumulant.stat.event.RecencyResult
import com.eignex.kumulant.stat.event.RunLengthResult
import com.eignex.kumulant.stat.forecast.ExponentialSmoothingResult
import com.eignex.kumulant.stat.quantile.QuantileResult
import com.eignex.kumulant.stat.quantile.ReservoirResult
import com.eignex.kumulant.stat.quantile.SketchResult
import com.eignex.kumulant.stat.quantile.SparseHistogramResult
import com.eignex.kumulant.stat.quantile.TDigestResult
import com.eignex.kumulant.stat.rate.CounterRateState
import com.eignex.kumulant.stat.rate.RateResult
import com.eignex.kumulant.stat.regression.GaussianNaiveBayesResult
import com.eignex.kumulant.stat.regression.SoftmaxRegressionState
import com.eignex.kumulant.stat.regression.glm.DiagonalRegressionResult
import com.eignex.kumulant.stat.regression.glm.PrecisionRegressionResult
import com.eignex.kumulant.stat.regression.glm.StochasticRegressionResult
import com.eignex.kumulant.stat.regression.glm.UnivariateRegressionResult
import com.eignex.kumulant.stat.regression.tree.ClassCountsResult
import com.eignex.kumulant.stat.regression.tree.TreeState
import com.eignex.kumulant.stat.score.AucResult
import com.eignex.kumulant.stat.score.ConfusionMatrixResult
import com.eignex.kumulant.stat.sketch.BloomFilterResult
import com.eignex.kumulant.stat.sketch.CountMinSketchResult
import com.eignex.kumulant.stat.sketch.SpaceSavingState
import com.eignex.kumulant.stat.summary.ArgMaxResult
import com.eignex.kumulant.stat.summary.ArgMinResult
import com.eignex.kumulant.stat.summary.BernoulliSumResult
import com.eignex.kumulant.stat.summary.MadResult
import com.eignex.kumulant.stat.summary.MaxResult
import com.eignex.kumulant.stat.summary.MinResult
import com.eignex.kumulant.stat.summary.MomentsResult
import com.eignex.kumulant.stat.summary.PairedSumResult
import com.eignex.kumulant.stat.summary.RangeResult
import com.eignex.kumulant.stat.summary.SumResult
import com.eignex.kumulant.stat.summary.SummaryResult
import com.eignex.kumulant.stat.summary.WeightedMeanResult
import com.eignex.kumulant.stat.summary.WeightedVarianceResult
import com.eignex.kumulant.stream.WindowState
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.polymorphic
import kotlinx.serialization.modules.subclass

/**
 * Polymorphic serializers for every [StatState] the library's stats and bandits export. Install
 * it in any kotlinx.serialization format to encode and decode states through [StatState], such as
 * `Json { serializersModule = statStateModule }` or `Cbor { serializersModule = statStateModule }`.
 * JSON needs `allowSpecialFloatingPointValues`, since empty extrema and sketches hold
 * infinities and `NaN`.
 */
val statStateModule: SerializersModule = SerializersModule {
    polymorphic(StatState::class) {
        subclass(StateList::class)
        subclass(GroupState::class)
        subclass(SumResult::class)
        subclass(WeightedMeanResult::class)
        subclass(MinResult::class)
        subclass(MaxResult::class)
        subclass(RangeResult::class)
        subclass(ArgMinResult::class)
        subclass(ArgMaxResult::class)
        subclass(MomentsResult::class)
        subclass(BernoulliSumResult::class)
        subclass(PairedSumResult::class)
        subclass(CrossingResult::class)
        subclass(RecencyResult::class)
        subclass(RunLengthResult::class)
        subclass(CusumResult::class)
        subclass(PageHinkleyResult::class)
        subclass(QuantileResult::class)
        subclass(SketchResult::class)
        subclass(SparseHistogramResult::class)
        subclass(TDigestResult::class)
        subclass(ClassCountsResult::class)
        subclass(HyperLogLogResult::class)
        subclass(BloomFilterResult::class)
        subclass(CountMinSketchResult::class)
        subclass(AucResult::class)
        subclass(ConfusionMatrixResult::class)
        subclass(ReliabilityResult::class)
        subclass(WeightedVarianceResult::class)
        subclass(SummaryResult::class)
        subclass(MadResult::class)
        subclass(RateResult::class)
        subclass(UnivariateRegressionResult::class)
        subclass(GaussianNaiveBayesResult::class)
        subclass(ExponentialSmoothingResult::class)
        subclass(GateState::class)
        subclass(HysteresisState::class)
        subclass(LagState::class)
        subclass(DerivativeState::class)
        subclass(ResampleState::class)
        subclass(WindowState::class)
        subclass(DecayingSumResult::class)
        subclass(DecayingVarianceResult::class)
        subclass(AdwinState::class)
        subclass(SpaceSavingState::class)
        subclass(ReservoirResult::class)
        subclass(CounterRateState::class)
        subclass(StochasticRegressionResult::class)
        subclass(DiagonalRegressionResult::class)
        subclass(PrecisionRegressionResult::class)
        subclass(SoftmaxRegressionState::class)
        subclass(TreeState::class)
        subclass(MultiArmedState::class)
        subclass(Exp3State::class)
        subclass(RouletteWheelState::class)
        subclass(RegressionContextualState::class)
        subclass(TrackedUnivariateState::class)
        subclass(TrackedContextualState::class)
    }
    // Optimizer moments are typed as vectors; states only ever hold dense ones.
    polymorphic(Vector::class) {
        subclass(DenseVector::class)
    }
}
