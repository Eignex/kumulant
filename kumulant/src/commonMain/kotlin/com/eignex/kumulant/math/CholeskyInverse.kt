package com.eignex.kumulant.math

import com.eignex.koblas.koblas
import com.eignex.util.linalg.DenseMatrix

private const val INVERSE_PANEL_WIDTH = 64

internal fun DenseMatrix.choleskyInverse(): DenseMatrix = choleskyInvertInto(DenseMatrix.zero(rows, cols))

internal fun DenseMatrix.choleskyInvertInto(out: DenseMatrix): DenseMatrix {
    require(rows == cols) { "cholesky factor must be square" }
    require(out.rows == rows && out.cols == rows) { "inverse destination must be ${rows}x$rows" }
    require(out.values !== values) { "inverse destination must not share the factor's storage" }
    val n = rows
    val panelWidth = if (n <= INVERSE_PANEL_WIDTH) 1 else INVERSE_PANEL_WIDTH
    var start = 0
    while (start < n) {
        val height = n - start
        val width = minOf(panelWidth, height)
        val factorOffset = offset + start + start * leadingDimension
        val rightOffset = out.offset + start + start * out.leadingDimension
        // The forward solve is zero above each identity column's diagonal. Only the trailing
        // system contributes to the lower triangle, which determines the symmetric inverse.
        for (j in 0 until width) {
            val column = rightOffset + j * out.leadingDimension
            out.values.fill(0.0, column, column + height)
            out.values[column + j] = 1.0
        }
        fun solve(transpose: Boolean) {
            if (width == 1) {
                koblas.trsv(
                    height, values, out.values, lower = true, transpose = transpose,
                    aOffset = factorOffset, lda = leadingDimension, xOffset = rightOffset,
                )
            } else {
                koblas.trsm(
                    height, width, values, out.values, lower = true, transpose = transpose,
                    aOffset = factorOffset, lda = leadingDimension, bOffset = rightOffset, ldb = out.leadingDimension,
                )
            }
        }
        solve(transpose = false)
        solve(transpose = true)
        start += width
    }
    out.mirrorLowerTriangle()
    return out
}

internal fun DenseMatrix.mirrorLowerTriangle() {
    for (j in 0 until rows - 1) {
        val diagonal = offset + j + j * leadingDimension
        koblas.copy(
            rows - j - 1, values, values,
            xOffset = diagonal + 1, yOffset = diagonal + leadingDimension, yStride = leadingDimension,
        )
    }
}
