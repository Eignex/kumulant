package com.eignex.kumulant.stat.decay

import kotlin.math.expm1
import kotlin.math.ln
import kotlin.time.Duration

// Keep nanosecond precision for nearby timestamps and the correct sign across the full Long range.
internal fun elapsedNanos(end: Long, start: Long): Double {
    val delta = end - start
    return if ((end < start) == (delta < 0L)) delta.toDouble() else end.toDouble() - start.toDouble()
}

/**
 * Shared decay strategy for exponentially weighted stats.
 *
 * Two clocks: [HalfLife] drives decay by wall-clock elapsed time; [Alpha] drives decay
 * by cumulative observation weight. Both parameterise the family with [alpha], the
 * rate parameter used in `exp(-alpha*progress)` - where *progress* is either nanoseconds
 * elapsed or weight accumulated depending on the clock.
 */
sealed interface DecayWeighting {
    /** Decay rate; larger alpha means faster decay. */
    val alpha: Double

    /**
     * Bias-correction factor `1 - exp(-alpha*w)`, the fraction of a running exponentially
     * weighted mean's bias that has been "worked off" after observing cumulative weight [w].
     * Returns 0 for w = 0 to avoid 0/0 when no observations have arrived.
     *
     * [expm1] preserves the relative precision of small corrections when the exponential
     * alone would round close to one.
     */
    fun correction(w: Double): Double {
        if (w == 0.0) return 0.0
        return -expm1(-alpha * w)
    }

    /** Time-driven decay: alpha = ln(2) / halfLife, progress measured in nanoseconds. */
    class HalfLife(
        /** Wall-clock half-life of past contributions. */
        val halfLife: Duration,
    ) : DecayWeighting {
        init {
            // inWholeNanoseconds truncates, so anything under 1ns (Duration.ZERO included) would
            // divide by zero and make alpha infinite, which poisons every later exp() with NaN.
            require(halfLife.inWholeNanoseconds > 0L) {
                "halfLife must be at least 1ns, got $halfLife"
            }
        }

        override val alpha: Double = ln(2.0) / halfLife.inWholeNanoseconds.toDouble()
    }

    /** Weight-driven decay: alpha given explicitly, progress measured in cumulative weight. */
    class Alpha(override val alpha: Double) : DecayWeighting {
        init {
            // A negative alpha is not a slow decay but exponential growth, and NaN poisons every
            // later term. Zero is allowed and means "never move": ExponentialSmoothingStat takes `beta = 0.0` to
            // disable trend smoothing, where the correction is a multiplier rather than a divisor.
            require(alpha >= 0.0 && alpha.isFinite()) {
                "alpha must be non-negative and finite, got $alpha"
            }
        }
    }
}

// At alpha == 0 the accumulator stays zero; return it directly to avoid 0/0 during debiasing.
internal fun DecayWeighting.debias(biased: Double, totalWeight: Double): Double {
    val correction = correction(totalWeight)
    return if (correction == 0.0) 0.0 else biased / correction
}
