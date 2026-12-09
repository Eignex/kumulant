package com.eignex.kumulant.operation

import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.HasCenterScale
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.schema.BandResult
import kotlin.time.Duration

// band derives the center / scale / lower / upper bounds from any inner stat whose
// result implements [HasCenterScale]. The wrapper forwards update/reset/create to the
// delegate; read projects to [BandResult]. Merge approximates the missing evidence
// with unit total weight split symmetrically around the remote center.

internal fun <R> SeriesStat<R>.band(k: Double): SeriesStat<BandResult>
    where R : HasCenterScale =
    BandSeriesStat(this, k)

internal class BandSeriesStat<R>(private val delegate: SeriesStat<R>, private val k: Double) :
    WindowsInside<BandResult, SeriesStat<BandResult>>,
    SeriesStat<BandResult> where R : HasCenterScale {

    override val concurrency: Concurrency get() = delegate.concurrency

    override fun update(value: Double, timestampNanos: Long, weight: Double) =
        delegate.update(value, timestampNanos, weight)

    override fun read(timestampNanos: Long): BandResult {
        val r = delegate.read(timestampNanos)
        val c = r.center
        val s = r.scale
        return BandResult(center = c, scale = s, k = k, lower = c - k * s, upper = c + k * s)
    }

    override fun merge(values: BandResult, timestampNanos: Long) {
        if (values.center.isNaN()) return
        if (values.scale.isNaN() || values.scale == 0.0) {
            delegate.update(values.center, timestampNanos)
        } else {
            delegate.update(values.center - values.scale, timestampNanos, 0.5)
            delegate.update(values.center + values.scale, timestampNanos, 0.5)
        }
    }

    override fun windowedInside(duration: Duration, slices: Int, concurrency: Concurrency): SeriesStat<BandResult> =
        BandSeriesStat(delegate.windowed(duration, slices, concurrency), k)

    override fun reset() = delegate.reset()

    override fun exportState(): StatState = delegate.exportState()

    override fun validateState(state: StatState) = delegate.validateState(state)

    override fun restoreState(state: StatState) = delegate.restoreState(state)

    override fun create(concurrency: Concurrency?): SeriesStat<BandResult> =
        BandSeriesStat(delegate.create(concurrency), k)
}
