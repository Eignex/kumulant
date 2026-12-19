package com.eignex.kumulant.math

import com.eignex.koblas.koblas
import com.eignex.util.linalg.DenseMatrix

internal fun updateCholeskyTrailing(out: DenseMatrix, start: Int, width: Int) {
    val first = start + width
    val height = out.rows - first
    if (height == 0) return
    val lda = out.leadingDimension
    koblas.syrk(
        height, width, -1.0, out.values, transpose = false, 1.0, out.values,
        lower = true,
        aOffset = out.offset + first + start * lda, lda = lda,
        cOffset = out.offset + first + first * lda, ldc = lda,
    )
}
