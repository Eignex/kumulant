package com.eignex.kumulant.math

import com.eignex.koblas.koblas
import com.eignex.util.linalg.DenseMatrix

private const val INVERSE_PANEL_WIDTH = 64

internal fun DenseMatrix.invertCholeskyPanels(out: DenseMatrix): DenseMatrix {
    val n = rows
    out.values.fill(0.0)
    var start = 0
    while (start < n) {
        val height = n - start
        val width = minOf(INVERSE_PANEL_WIDTH, height)
        val factorOffset = offset + start + start * leadingDimension
        val rightOffset = out.offset + start + start * out.leadingDimension
        for (j in 0 until width) out.values[rightOffset + j + j * out.leadingDimension] = 1.0
        // Column j has no forward-solve entries above j. The trailing factor therefore suffices
        // for its lower inverse entries; batching keeps those solves in matrix kernels.
        koblas.trsm(
            height, width, values, out.values,
            lower = true, aOffset = factorOffset, lda = leadingDimension,
            bOffset = rightOffset, ldb = out.leadingDimension,
        )
        koblas.trsm(
            height, width, values, out.values,
            lower = true, transpose = true, aOffset = factorOffset, lda = leadingDimension,
            bOffset = rightOffset, ldb = out.leadingDimension,
        )
        start += width
    }
    for (j in 0 until n) {
        for (i in j + 1 until n) out[j, i] = out[i, j]
    }
    return out
}
