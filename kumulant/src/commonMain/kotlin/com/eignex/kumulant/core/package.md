# Package com.eignex.kumulant.core

Foundation types every other package builds on. Everything else in the
library imports from here: the modality interfaces, the result hierarchy,
the cross-cutting result traits, and the concurrency contract.

## The Stat contract

[Stat] is the root interface for all accumulators. A stat is built once,
fed observations through `update`, snapshotted with `read`, and combined
with peers via `merge`. The exact signature of `update` depends on the
modality.

### The five modalities

| Interface | update | Typical input |
|-----------|--------|---------------|
| [SeriesStat] | `update(value: Double, weight: Double = 1.0)` | One scalar per observation |
| [DiscreteStat] | `update(value: Long, weight: Double = 1.0)` | Opaque keys, integer counts |
| [PairedStat] | `update(x: Double, y: Double, weight: Double = 1.0)` | Scalar `(x, y)` pairs |
| [VectorStat] | `update(vector: Vector, weight: Double = 1.0)` | Multi-channel observations |
| [RegressionStat] | `update(x: Vector, y: Double, weight: Double = 1.0)` | Vector covariate, scalar response |

Every `update` overload has a sibling that takes an explicit
`timestampNanos`; the no-timestamp form stamps nanoseconds since the Unix
epoch, monotonic within a process. Stats that ignore time
silently drop the stamp. Stats that care about it (rates, windowed
wrappers, decaying accumulators) treat it as the ordering signal; pass a
monotonic stamp when replaying a log.

[VectorStat] and [RegressionStat] both accept a `Vector`
([com.eignex.util.linalg.Vector]) so sparse callers can feed
sparse vectors without materialising them. Each also exposes a
`DoubleArray` convenience overload that wraps the array in an
`DenseVector` before forwarding.

### Snapshots

A [Result] is an immutable snapshot of a stat's state at a moment in
time. Concrete results are `@Serializable` data classes so the same
value that comes out of `read` goes into `merge` over the wire. The
serializer round-trip is the merge boundary; workers can ship snapshots
across a process boundary without sharing live stats.

[ResultList] wraps an ordered list of results with per-entry names; it is
the result type of fan-out wrappers ([com.eignex.kumulant.schema.spec.Vectorized],
the various `ListStats` materializations) so consumers can look up
per-entry snapshots by name or position.

[IndexedResult] wraps an inner result with the coordinate index currently
being evaluated. Per-coordinate feedback wrappers in the schema layer
pass this to the projection AST so it can branch on `VIndex` and still
address primary-snapshot fields (`Center`, `Scale`, `Low`, `High`).

### Restoring state

[Stat.merge] may approximate, so it is not a way to persist a stat. [Restorable]
is: `exportState()` returns a [StatState] with the least a fresh instance needs to
continue, and `restoreState(state)` replaces the state of a fresh instance built
from the same spec. Later updates and reads on the restored instance then behave
like the original's up to floating-point rounding. Random number streams are not
part of the state, so a restored instance draws from a fresh stream.

Every stat and bandit implements it. Stats whose [Result] carries enough to
continue export that result as their state, even when restoring rebuilds
internals from it with rounding, such as a variance accumulator rebuilt from its
variance and weight.
The others export a small state class of their own: window slices, decay
landmarks, tree split evidence, optimizer moments, ADWIN buckets, counter-rate
samples and the position of a throttle, lag or resampler. Containers export
their children's states, nested like the stats ([StateList] for positional
children), and stateless wrappers export their inner stat's state. Timestamps in
a state are on the clock the stat was fed. A state that does not match the
target's structure or configuration is rejected before anything changes.

Bandits export their arms' stat states plus what later rounds need beyond them:
the step that drives a multi-armed bandit's exploration schedule, Exp3's pulls
still awaiting feedback with their play probabilities, the open segment of a
roulette wheel, a contextual bandit's pooling regressor and a tracked bandit's
trackers. Policy counters such as UCB's total sample weight are rebuilt from the
restored arms. A bandit's random source is never part of its state; a restored
bandit draws from the source it was built with.

States use typed fields, so any kotlinx.serialization format can persist them;
install [com.eignex.kumulant.schema.statStateModule] to decode one through
[StatState]. [Restorable] links a compile-checked example.

## Cross-cutting result traits

Traits in `StatTraits.kt` surface on multiple stat families. A consumer
written against a trait works for every concrete result that implements
it; that is how one downstream pipeline handles both a univariate fit
and a multivariate one, or both a `MeanStat` and a `DecayingMeanStat`.

| Trait | Exposes |
|-------|---------|
| [HasRate] | `rate` (events per second), `per(duration)` |
| [HasSampleVariance] | `totalWeights`, `variance`, `stdDev`, `sampleVariance`, `sampleStdDev` |
| [HasShapeMoments] | extends `HasSampleVariance` with `m3`, `m4`, `skewness`, `kurtosis`, and the size-adjusted unbiased variants |
| [HasLinearModel] | `weights: Vector`, `bias: Double`, `predict(Vector)` over a fitted hyperplane |
| [HasSlope] | scalar special case: `slope`, `intercept`, `predict(Double)`; implements `HasLinearModel` |
| [HasRegression] | `sse`, `ssr`, `mse`, `rmse`, `rSquared` on top of `HasSampleVariance` |
| [HasCenterScale] | `center: Double`, `scale: Double`; consumed by standardize projections and the band wrapper |
| [HasMinMax] | `min: Double`, `max: Double`; consumed by min-max projections |

## Concurrency contract

[Concurrency] is the deployment knob; `None` / `Relaxed` / `Strict` /
`HighWrite`. Each stat translates the chosen level into a cell encoding
and lock strategy that honours it for the stat's mathematical structure.
The enum's own KDoc covers the four modes in detail; the short version:

- `None`: single-threaded, no synchronisation, default.
- `Relaxed`: atomic cells for additive and monotonic stats; coupled recurrences
  can drift without a numerical error bound. Structures requiring serial mutation lock.
- `Strict`: locks coupled recurrences. Independently updated cells can still produce
  a snapshot spanning several updates; floating-point results depend on update order.
- `HighWrite`: striped adders for additive JVM stats, with reads that sum stripes
  without an atomic snapshot; follows `Strict` for coupled state and on other platforms.

To give a coherent bag of stats one contract, declare them in a
[com.eignex.kumulant.schema.runtime.StatSchema] and pass the level to the
group that materializes it, which applies it to every stat the schema
describes, nested groups included. The schema carries no level of its own,
so the same one can back a single-threaded shard and a contended
coordinator.

## Reading an empty accumulator

`read()` on a stat that has seen no observations is always legal and never
throws. What it reports depends on whether the statistic has a meaningful
identity element:

| Family | Empty read reports |
|--------|--------------------|
| Sum, Count, BernoulliSum | `0.0`, the additive identity |
| Min, Max, Range | `+Infinity` / `-Infinity`, the comparison identities |
| BucketHistogram, Reservoir | empty arrays |
| DDSketch, TDigest, Mad | `NaN` per quantile |
| Auc | `NaN` |
| Mean, Variance, Moments, Summary | `0.0` for every field, including Summary's min and max |

Sums and extrema report their identity elements. Quantile sketches and AUC
report `NaN` when no estimate exists. Mean, variance, and moments use zero-valued
empty results, so zero alone does not distinguish an empty stream from observed
zeros. For results implementing [HasObservationCount], check
[HasObservationCount.isEmpty] before interpreting the estimate:

```kotlin
val r = sketch.read()
if (!r.isEmpty) report(r.quantiles.last())
```

The count is spelled `totalWeights` on most results, `totalSeen` on the
sketches and `totalWeight` on a few others; `HasObservationCount` normalises
that, so `isEmpty` is the same check everywhere it is implemented.

## Lifecycle

@sample com.eignex.kumulant.samples.basicMeanLifecycle
