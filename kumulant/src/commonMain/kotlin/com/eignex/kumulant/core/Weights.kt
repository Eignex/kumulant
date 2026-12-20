package com.eignex.kumulant.core

import kotlin.math.abs
import kotlin.math.sqrt

private val MIN_NORMAL = Double.fromBits(1L shl 52)

internal fun weightedMeanIncrement(delta: Double, weight: Double, total: Double): Double {
    val fraction = weight / total
    if (fraction >= MIN_NORMAL) return delta * fraction
    // A subnormal or zero ratio can still scale a large deviation to a normal increment.
    val root = sqrt(weight) / sqrt(total)
    return delta * root * root
}

internal fun momentCorrection(left: Double, right: Double, total: Double, dx: Double, dy: Double = dx): Double {
    // The larger weight's share is at least half. Apply it to the paired deviations
    // before multiplying by the smaller weight, which may itself be subnormal.
    val share = maxOf(left, right) / total
    val weight = minOf(left, right)
    val product = dx * dy * share
    if (product.isFinite() && (abs(product) >= MIN_NORMAL || dx == 0.0 || dy == 0.0)) return product * weight

    // If the deviation product exceeds the normal range, split its scale between both axes.
    val scale = sqrt(weight) * sqrt(share)
    return (dx * scale) * (dy * scale)
}

// Keep these predicates inline on targets without JIT inlining; they run on every update.
// Non-finite weights cannot be used in the weighted recurrences without corrupting state.
@Suppress("NOTHING_TO_INLINE")
internal inline fun Double.isInertWeight(): Boolean = !isFinite() || this == 0.0

// Monotone sketches use this predicate to ignore downdates as well as inert weights.
@Suppress("NOTHING_TO_INLINE")
internal inline fun Double.isNotPositiveWeight(): Boolean = !(this > 0.0) || !isFinite()

// Welford recurrences divide by the updated total; a non-positive total corrupts later updates.
// Under Relaxed concurrency, validation and the following update can race.
internal fun requireLiveWeight(currentTotal: Double, weight: Double) {
    // Non-finite weights are no-ops, including when this guard is called directly.
    if (!weight.isFinite()) return
    require(currentTotal + weight > 0.0) {
        "weight $weight would take the accumulated weight from $currentTotal to " +
            "${currentTotal + weight}; a downdate must leave a positive total"
    }
}

// toInt() truncates fractions and maps NaN to zero, so an exact round-trip is required.
// The -1 sentinel avoids boxing a nullable result on the update path.
@Suppress("NOTHING_TO_INLINE")
internal inline fun Double.asClassLabel(numClasses: Int): Int {
    val c = toInt()
    return if (c.toDouble() == this && c >= 0 && c < numClasses) c else -1
}
