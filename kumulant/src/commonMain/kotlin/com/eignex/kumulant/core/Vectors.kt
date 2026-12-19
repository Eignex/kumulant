package com.eignex.kumulant.core

import com.eignex.koblas.koblas
import com.eignex.util.linalg.DenseMatrix
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.SparseVector
import com.eignex.util.linalg.Vector
import com.eignex.util.linalg.forEachStored

// A short vector can produce a plausible prediction from only part of the model.
// Avoid call overhead on targets without JIT inlining.
@Suppress("NOTHING_TO_INLINE")
internal inline fun Vector.requireFeatureSize(expected: Int) {
    require(size == expected) { "x.size=$size, expected $expected" }
}

internal fun Vector.hasNonFiniteStored(): Boolean {
    var nonFinite = false
    forEachStored { _, value -> if (!value.isFinite()) nonFinite = true }
    return nonFinite
}

internal fun requirePositiveFeatureSize(featureSize: Int) {
    require(featureSize > 0) { "featureSize must be positive, got $featureSize" }
}

internal fun requireAtLeastTwoClasses(numClasses: Int) {
    require(numClasses >= 2) { "numClasses must be >= 2; got $numClasses" }
}

internal fun requirePositiveBins(numBins: Int) {
    require(numBins > 0) { "numBins must be > 0; got $numBins" }
}

internal fun requireMergeFeatureSize(incoming: Int, own: Int) {
    require(incoming == own) { "merge: featureSize mismatch $incoming vs $own" }
}

internal infix fun Vector.dot(other: Vector): Double {
    require(size == other.size) { "dot: sizes differ, $size and ${other.size}" }
    return when {
        this is DenseVector && other is DenseVector ->
            koblas.dot(size, values, other.values, offset, stride, other.offset, other.stride)

        this is SparseVector -> sparseDot(this, other)

        other is SparseVector -> sparseDot(other, this)

        else -> {
            var total = 0.0
            for (i in 0 until size) total += this[i] * other[i]
            total
        }
    }
}

internal fun Vector.sum(): Double = when (this) {
    is DenseVector -> koblas.sum(size, values, offset, stride)
    is SparseVector -> koblas.sum(nnz, values)
    else -> {
        var total = 0.0
        for (i in 0 until size) total += this[i]
        total
    }
}

internal fun Vector.norm(): Double = when (this) {
    is DenseVector -> koblas.nrm2(size, values, offset, stride)
    is SparseVector -> koblas.nrm2(nnz, values)
    else -> koblas.nrm2(size, toDoubleArray())
}

internal fun DenseVector.copyFrom(other: Vector) {
    require(size == other.size) { "copyFrom: sizes differ, $size and ${other.size}" }
    when (other) {
        is DenseVector -> koblas.copy(size, other.values, values, other.offset, other.stride, offset, stride)

        is SparseVector -> {
            if (stride == 1) {
                values.fill(0.0, offset, offset + size)
            } else {
                for (i in 0 until size) values[offset + i * stride] = 0.0
            }
            val indices = other.indices
            val vals = other.values
            for (k in 0 until other.nnz) values[offset + indices[k] * stride] = vals[k]
        }

        else -> {
            val snapshot = other.toDoubleArray()
            koblas.copy(size, snapshot, values, yOffset = offset, yStride = stride)
        }
    }
}

internal fun DenseMatrix.copyFrom(other: DenseMatrix) {
    require(rows == other.rows && cols == other.cols) {
        "copyFrom: shape mismatch (${rows}x$cols) vs (${other.rows}x${other.cols})"
    }
    if (rows == 0 || cols == 0) return
    val source = if (values === other.values) other.copy() else other
    for (j in 0 until cols) {
        val srcStart = source.offset + j * source.leadingDimension
        val dstStart = offset + j * leadingDimension
        source.values.copyInto(values, dstStart, srcStart, srcStart + rows)
    }
}

private fun sparseDot(sparse: SparseVector, other: Vector): Double {
    val indices = sparse.indices
    val values = sparse.values
    val nnz = sparse.nnz
    return when (other) {
        is DenseVector -> {
            var total = 0.0
            val ov = other.values
            val off = other.offset
            val st = other.stride
            for (k in 0 until nnz) total += values[k] * ov[off + indices[k] * st]
            total
        }

        is SparseVector -> {
            val otherIndices = other.indices
            val otherValues = other.values
            val otherNnz = other.nnz
            var i = 0
            var j = 0
            var total = 0.0
            while (i < nnz && j < otherNnz) {
                val ai = indices[i]
                val bj = otherIndices[j]
                when {
                    ai == bj -> {
                        total += values[i] * otherValues[j]
                        i++
                        j++
                    }

                    ai < bj -> i++

                    else -> j++
                }
            }
            total
        }

        else -> {
            var total = 0.0
            for (k in 0 until nnz) total += values[k] * other[indices[k]]
            total
        }
    }
}
