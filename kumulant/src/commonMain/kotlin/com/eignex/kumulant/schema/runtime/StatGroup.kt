package com.eignex.kumulant.schema.runtime

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.DiscreteStat
import com.eignex.kumulant.core.PairedStat
import com.eignex.kumulant.core.RegressionStat
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.Stat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.VectorStat
import com.eignex.kumulant.core.combinedConcurrency
import com.eignex.kumulant.core.requireState
import com.eignex.kumulant.operation.appendWindowSlice
import com.eignex.kumulant.operation.createWindowSlice
import com.eignex.kumulant.schema.*
import com.eignex.kumulant.schema.spec.*
import com.eignex.util.linalg.Vector

/**
 * Internal base shared by [StatGroup], [PairedStatGroup], and [VectorStatGroup]. Holds the
 * spec list and provides the modality-agnostic [read] / [merge] / [reset] implementations.
 */
sealed class AbstractStatGroup<S : Stat<*>>(
    protected val stats: List<BoundStat<*, out S, *>>,
    protected val concurrencyOverride: Concurrency?,
) : GroupedStat {
    init {
        // read() keys results by name, so a duplicate would silently drop one stat's result and then
        // feed the survivor's back into both on merge.
        requireUniqueNames(stats.map { (key, _) -> key.name to key }, this::class.simpleName ?: "StatGroup")
    }

    /** The weakest child guarantee; the requested mode applies when constructing fresh children. */
    final override val concurrency: Concurrency =
        stats.map { (_, stat) -> stat.concurrency }.combinedConcurrency(concurrencyOverride ?: Concurrency.None)

    final override fun read(timestampNanos: Long): GroupResult =
        GroupResult(stats.associate { (key, stat) -> key.name to stat.read(timestampNanos) })

    final override fun validateMerge(values: GroupResult) {
        for ((key, stat) in stats) {
            val result = values.results[key.name] ?: continue
            validateMergeEntry(stat, result, key.name)
        }
    }

    final override fun merge(values: GroupResult, timestampNanos: Long) {
        validateMerge(values)
        for ((key, stat) in stats) mergeEntry(values, key, stat, timestampNanos)
    }

    final override fun reset() {
        for ((_, stat) in stats) stat.reset()
    }

    final override fun exportState(): GroupState =
        GroupState(stats.associate { (key, stat) -> key.name to stat.exportState() })

    final override fun validateState(state: StatState) {
        val states = state.requireState<GroupState>(this).states
        val names = stats.map { (key, _) -> key.name }
        require(states.keys == names.toSet()) {
            "${this::class.simpleName} state has entries ${states.keys}, expected $names"
        }
        for ((key, stat) in stats) stat.validateState(states.getValue(key.name))
    }

    // Every entry is validated before any is restored, so a mismatch leaves all of them unchanged.
    final override fun restoreState(state: StatState) {
        validateState(state)
        val states = (state as GroupState).states
        for ((key, stat) in stats) stat.restoreState(states.getValue(key.name))
    }
}

/** Fans each update out to a heterogeneous list of [SeriesStat]s and reports their results keyed by name. */
class StatGroup(stats: List<BoundStat<*, out SeriesStat<*>, *>>, concurrency: Concurrency? = null) :
    AbstractStatGroup<SeriesStat<*>>(stats, concurrency),
    SeriesStat<GroupResult> {

    constructor(
        vararg stats: BoundStat<*, out SeriesStat<*>, *>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.asList(), concurrency = concurrency)

    constructor(
        vararg stats: Pair<StatKey<*>, SeriesStat<*>>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.map { toSpec(it.first, it.second) }, concurrency = concurrency)

    constructor(schema: StatSchema, concurrency: Concurrency = Concurrency.None) :
        this(stats = seriesSpecs(schema, concurrency), concurrency = concurrency)

    override fun update(value: Double, timestampNanos: Long, weight: Double) {
        for ((_, stat) in stats) stat.update(value, timestampNanos, weight)
    }

    internal fun createSlice(mode: Concurrency, start: Long): StatGroup =
        StatGroup(stats.map { (key, stat) -> toSpec(key, stat.createWindowSlice(mode, start)) }, mode)

    // Both groups come from the same window template, so entries match by position and result type.
    @Suppress("UNCHECKED_CAST")
    internal fun appendSlice(slice: StatGroup, timestampNanos: Long) {
        for (i in stats.indices) {
            val child = stats[i].stat as Stat<Result>
            child.appendWindowSlice(slice.stats[i].stat as Stat<Result>, timestampNanos)
        }
    }

    override fun create(concurrency: Concurrency?): SeriesStat<GroupResult> {
        val effectiveConcurrency = concurrency ?: this.concurrencyOverride
        val newStats = stats.map { (key, stat) -> toSpec(key, stat.create(concurrency ?: stat.concurrency)) }
        return StatGroup(stats = newStats, concurrency = effectiveConcurrency)
    }
}

/** [StatGroup] variant over paired (x, y) inputs. */
class PairedStatGroup(stats: List<BoundStat<*, out PairedStat<*>, *>>, concurrency: Concurrency? = null) :
    AbstractStatGroup<PairedStat<*>>(stats, concurrency),
    PairedStat<GroupResult> {

    constructor(
        vararg stats: BoundStat<*, out PairedStat<*>, *>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.asList(), concurrency = concurrency)

    constructor(
        vararg stats: Pair<StatKey<*>, PairedStat<*>>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.map { toSpec(it.first, it.second) }, concurrency = concurrency)

    constructor(schema: StatSchema, concurrency: Concurrency = Concurrency.None) :
        this(stats = pairedSpecs(schema, concurrency), concurrency = concurrency)

    override fun update(x: Double, y: Double, timestampNanos: Long, weight: Double) {
        for ((_, stat) in stats) stat.update(x, y, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): PairedStat<GroupResult> {
        val effectiveConcurrency = concurrency ?: this.concurrencyOverride
        val newStats = stats.map { (key, stat) -> toSpec(key, stat.create(concurrency ?: stat.concurrency)) }
        return PairedStatGroup(stats = newStats, concurrency = effectiveConcurrency)
    }
}

/** [StatGroup] variant over vector inputs. */
class VectorStatGroup(stats: List<BoundStat<*, out VectorStat<*>, *>>, concurrency: Concurrency? = null) :
    AbstractStatGroup<VectorStat<*>>(stats, concurrency),
    VectorStat<GroupResult> {

    constructor(
        vararg stats: BoundStat<*, out VectorStat<*>, *>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.asList(), concurrency = concurrency)

    constructor(
        vararg stats: Pair<StatKey<*>, VectorStat<*>>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.map { toSpec(it.first, it.second) }, concurrency = concurrency)

    constructor(schema: StatSchema, concurrency: Concurrency = Concurrency.None) :
        this(stats = vectorSpecs(schema, concurrency), concurrency = concurrency)

    override fun update(vector: Vector, timestampNanos: Long, weight: Double) {
        for ((_, stat) in stats) stat.update(vector, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): VectorStat<GroupResult> {
        val effectiveConcurrency = concurrency ?: this.concurrencyOverride
        val newStats = stats.map { (key, stat) -> toSpec(key, stat.create(concurrency ?: stat.concurrency)) }
        return VectorStatGroup(stats = newStats, concurrency = effectiveConcurrency)
    }
}

/**
 * [StatGroup] variant over regression inputs, so a schema's `regression` entries have a home.
 *
 * Without it the declarator was reachable but unusable: every other group filters the schema by modality
 * with `mapNotNull`, so a regression entry was silently skipped and the failure surfaced only as a missing
 * key at read time.
 *
 * Every entry must expect the same feature width, since one update fans out to all of them.
 */
class RegressionStatGroup(stats: List<BoundStat<*, out RegressionStat<*>, *>>, concurrency: Concurrency? = null) :
    AbstractStatGroup<RegressionStat<*>>(stats, concurrency),
    RegressionStat<GroupResult> {

    constructor(
        vararg stats: BoundStat<*, out RegressionStat<*>, *>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.asList(), concurrency = concurrency)

    constructor(
        vararg stats: Pair<StatKey<*>, RegressionStat<*>>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.map { toSpec(it.first, it.second) }, concurrency = concurrency)

    constructor(schema: StatSchema, concurrency: Concurrency = Concurrency.None) :
        this(stats = regressionSpecs(schema, concurrency), concurrency = concurrency)

    override val featureSize: Int = stats.firstOrNull()?.let { (_, stat) -> stat.featureSize }
        ?: error("RegressionStatGroup requires at least one entry")

    init {
        for ((key, stat) in stats) {
            require(stat.featureSize == featureSize) {
                "RegressionStatGroup entry '${key.name}' has featureSize=${stat.featureSize}, expected $featureSize"
            }
        }
    }

    override fun update(x: Vector, y: Double, timestampNanos: Long, weight: Double) {
        for ((_, stat) in stats) stat.update(x, y, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): RegressionStat<GroupResult> {
        val effectiveConcurrency = concurrency ?: this.concurrencyOverride
        val newStats = stats.map { (key, stat) -> toSpec(key, stat.create(concurrency ?: stat.concurrency)) }
        return RegressionStatGroup(stats = newStats, concurrency = effectiveConcurrency)
    }
}

/** [StatGroup] variant over discrete (Long) inputs. */
class DiscreteStatGroup(stats: List<BoundStat<*, out DiscreteStat<*>, *>>, concurrency: Concurrency? = null) :
    AbstractStatGroup<DiscreteStat<*>>(stats, concurrency),
    DiscreteStat<GroupResult> {

    constructor(
        vararg stats: BoundStat<*, out DiscreteStat<*>, *>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.asList(), concurrency = concurrency)

    constructor(
        vararg stats: Pair<StatKey<*>, DiscreteStat<*>>,
        concurrency: Concurrency? = null,
    ) : this(stats = stats.map { toSpec(it.first, it.second) }, concurrency = concurrency)

    constructor(schema: StatSchema, concurrency: Concurrency = Concurrency.None) :
        this(stats = discreteSpecs(schema, concurrency), concurrency = concurrency)

    override fun update(value: Long, timestampNanos: Long, weight: Double) {
        for ((_, stat) in stats) stat.update(value, timestampNanos, weight)
    }

    override fun create(concurrency: Concurrency?): DiscreteStat<GroupResult> {
        val effectiveConcurrency = concurrency ?: this.concurrencyOverride
        val newStats = stats.map { (key, stat) -> toSpec(key, stat.create(concurrency ?: stat.concurrency)) }
        return DiscreteStatGroup(stats = newStats, concurrency = effectiveConcurrency)
    }
}
