package com.eignex.kumulant.math

import com.eignex.koblas.koblas
import com.eignex.util.linalg.DenseVector
import com.eignex.util.linalg.SparseVector
import com.eignex.util.linalg.Vector
import com.eignex.util.linalg.forEachStored
import kotlin.math.hypot

internal infix fun Vector.dot(other: Vector): Double {
    require(size == other.size) { "dot: sizes differ, $size and ${other.size}" }
    return when {
        other is DenseVector -> dotDense(other.values, other.offset, other.stride)
        this is DenseVector -> other.dotDense(values, offset, stride)
        this is SparseVector && other is SparseVector -> sparseDot(this, other)
        other is SparseVector -> other.storedDot(this)
        else -> storedDot(other)
    }
}

internal infix fun Vector.dot(other: DoubleArray): Double {
    require(size == other.size) { "dot: sizes differ, $size and ${other.size}" }
    return dotDense(other, 0, 1)
}

private fun Vector.dotDense(data: DoubleArray, offset: Int, stride: Int): Double {
    if (this is DenseVector) return koblas.dot(size, data, values, offset, stride, this.offset, this.stride)
    var total = 0.0
    forEachStored { i, value -> total += value * data[offset + i * stride] }
    return total
}

private fun Vector.storedDot(other: Vector): Double {
    var total = 0.0
    forEachStored { i, value -> total += value * other[i] }
    return total
}

private fun sparseDot(a: SparseVector, b: SparseVector): Double {
    val ai = a.indices
    val bi = b.indices
    val av = a.values
    val bv = b.values
    var i = 0
    var j = 0
    var total = 0.0
    while (i < a.nnz && j < b.nnz) {
        when {
            ai[i] < bi[j] -> i++
            ai[i] > bi[j] -> j++
            else -> {
                total += av[i] * bv[j]
                i++
                j++
            }
        }
    }
    return total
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
    else -> borrowedNorm2(this)
}

private fun borrowedNorm2(v: Vector): Double {
    var norm = 0.0
    for (i in 0 until v.size) {
        val value = v[i]
        if (value.isNaN()) return Double.NaN
        norm = hypot(norm, value)
    }
    return norm
}

internal fun Vector.copyInto(destination: DoubleArray) {
    require(size == destination.size) { "copyInto: sizes differ, $size and ${destination.size}" }
    when (this) {
        is DenseVector -> koblas.copy(size, values, destination, offset, stride)
        is SparseVector -> {
            if (nnz < size) destination.fill(0.0)
            forEachStored { i, value -> destination[i] = value }
        }
        else -> for (i in destination.indices) destination[i] = this[i]
    }
}
