package com.eignex.kumulant.math

import com.eignex.util.linalg.DenseMatrix
import kotlin.math.abs
import kotlin.math.min
import kotlin.math.sqrt
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame
import kotlin.test.assertTrue

class CholeskyTest {
    @Test
    fun `factorization recovers a known factor across block boundaries`() {
        for (n in listOf(0, 1, 63, 64, 65, 71, 75, 79, 129, 257)) {
            val tail = 1.0 / (n + 1)
            val a = DenseMatrix.wrap(
                n,
                n,
                DoubleArray(n * n) { index ->
                    val i = index % n
                    val j = index / n
                    if (i < j) Double.NaN else min(i, j) * tail * tail + if (i == j) 4.0 else 2.0 * tail
                },
            )
            val original = a.values.copyOf()

            val factor = a.cholesky()

            var maxError = 0.0
            for (j in 0 until n) {
                for (i in 0 until n) {
                    val expected = if (i < j) {
                        0.0
                    } else if (i == j) {
                        2.0
                    } else {
                        tail
                    }
                    maxError = maxOf(maxError, abs(expected - factor[i, j]))
                }
            }
            assertTrue(maxError < 1e-12, "n=$n factor error=$maxError")
            assertContentEquals(original, a.values)
        }
    }

    @Test
    fun `factorization overwrites a reused destination without changing its input`() {
        val a = DenseMatrix.diagonal(65, 4.0)
        a[64, 0] = 2.0
        a[64, 64] = 5.0
        val original = a.values.copyOf()
        val out = DenseMatrix.wrap(65, 65, DoubleArray(65 * 65) { Double.NaN })

        repeat(2) {
            val factor = a.choleskyInto(out)

            assertSame(out, factor)
            for (j in 0 until 65) {
                for (i in 0 until 65) {
                    val expected = if (i == j) {
                        2.0
                    } else if (i == 64 && j == 0) {
                        1.0
                    } else {
                        0.0
                    }
                    assertEquals(expected, out[i, j])
                }
            }
            assertContentEquals(original, a.values)
        }
    }

    @Test
    fun `factorization allows the destination to share input storage`() {
        for (sameMatrix in listOf(true, false)) {
            val a = DenseMatrix.diagonal(65, 4.0)
            a[64, 0] = 2.0
            a[64, 64] = 5.0
            for (j in 0 until 65) for (i in 0 until j) a[i, j] = Double.NaN
            val out = if (sameMatrix) a else DenseMatrix.wrap(65, 65, a.values)

            val factor = a.choleskyInto(out)

            assertSame(out, factor)
            for (j in 0 until 65) {
                for (i in 0 until 65) {
                    val expected = if (i == j) {
                        2.0
                    } else if (i == 64 && j == 0) {
                        1.0
                    } else {
                        0.0
                    }
                    assertEquals(expected, factor[i, j])
                }
            }
        }
    }

    @Test
    fun `factorization reconstructs nearly dependent columns across blocks`() {
        for (epsilon in listOf(1e-4, 1e-8)) {
            val n = 129
            val a = DenseMatrix.wrap(
                n,
                n,
                DoubleArray(n * n) { index ->
                    if (index % n == index / n) 1.0 + epsilon else 1.0
                },
            )

            val factor = a.cholesky()

            var maxError = 0.0
            for (j in 0 until n) {
                for (i in j until n) {
                    var reconstructed = 0.0
                    for (k in 0..j) reconstructed += factor[i, k] * factor[j, k]
                    maxError = maxOf(maxError, abs(reconstructed - a[i, j]))
                }
            }
            assertTrue(maxError < 1e-12, "epsilon=$epsilon reconstruction error=$maxError")
        }
    }

    @Test
    fun `factorization holds its accuracy across extreme scales`() {
        for (scale in listOf(1e-100, 1.0, 1e100)) {
            val n = 129
            val tail = 0.01
            val a = DenseMatrix.wrap(
                n,
                n,
                DoubleArray(n * n) { index ->
                    val i = index % n
                    val j = index / n
                    val sign = if ((i + j) % 2 == 0) 1.0 else -1.0
                    val entry = if (i == j) 4.0 + j * tail * tail else sign * (min(i, j) * tail * tail + 2.0 * tail)
                    if (i < j) Double.NaN else entry * scale * scale
                },
            )

            val factor = a.choleskyInto(a)

            var maxError = 0.0
            for (j in 0 until n) {
                for (i in 0 until n) {
                    val sign = if ((i + j) % 2 == 0) 1.0 else -1.0
                    val expected = if (i < j) {
                        0.0
                    } else if (i == j) {
                        2.0
                    } else {
                        sign * tail
                    }
                    maxError = maxOf(maxError, abs(factor[i, j] / scale - expected))
                }
            }
            assertTrue(maxError < 1e-12, "scale=$scale factor error=$maxError")
        }
    }

    @Test
    fun `zero coefficients preserve the first failing pivot with infinite column tails`() {
        for (tail in listOf(1e200, Double.POSITIVE_INFINITY)) {
            val a = DenseMatrix.diagonal(66, 1.0)
            a[0, 0] = 1e-300
            a[65, 0] = tail

            val error = assertFailsWith<NotPositiveDefinite> { a.cholesky() }

            assertEquals(65, error.pivotIndex)
            assertEquals(Double.NEGATIVE_INFINITY, error.pivot)
        }
    }

    @Test
    fun `regularization bounds a corrected column across a block boundary`() {
        for (pivot in listOf(-1.0, 0.0, 1e-12)) {
            val a = DenseMatrix.diagonal(66, 1.0)
            a[64, 0] = 1.0
            a[65, 0] = 2.0
            a[64, 64] = 1.0 + pivot
            a[65, 64] = 5.0
            a[65, 65] = 6.0

            val factor = a.cholesky(CholeskyPolicy.Regularize())

            assertEquals(3.0, factor[64, 64])
            assertEquals(1.0, factor[65, 64])
            assertEquals(1.0, factor[65, 65])
        }
    }

    @Test
    fun `every policy reports NaN pivots beyond the first block`() {
        for (policy in listOf(CholeskyPolicy.Strict, CholeskyPolicy.Regularize())) {
            for (pivot in listOf(64, 65, 128)) {
                val a = DenseMatrix.diagonal(129, 1.0)
                a[pivot, pivot] = Double.NaN

                val error = assertFailsWith<NotPositiveDefinite> { a.cholesky(policy) }

                assertEquals(pivot, error.pivotIndex)
                assertTrue(error.pivot.isNaN())
            }
        }
        val factor = DenseMatrix.diagonal(129, 4.0).cholesky()
        for (i in 0 until 129) assertEquals(2.0, factor[i, i])
    }

    @Test
    fun `regularization uses the column tail outside the diagonal block after a rejected trial`() {
        val a = DenseMatrix.diagonal(65, 4.0)
        a[20, 20] = 0.0
        a[64, 20] = 3.0
        a[64, 64] = 2.0

        a.choleskyInto(a, CholeskyPolicy.Regularize())

        for (i in 0 until 20) assertEquals(2.0, a[i, i])
        assertEquals(3.0, a[20, 20])
        assertEquals(1.0, a[64, 20])
        assertEquals(1.0, a[64, 64])
    }

    @Test
    fun `strict factorization rejects the first non-positive pivot`() {
        for (diagonal in listOf(0.0, -1.0)) {
            val a = DenseMatrix.wrap(2, 2, doubleArrayOf(1.0, 0.0, 0.0, diagonal))

            val error = assertFailsWith<NotPositiveDefinite> { a.cholesky() }

            assertEquals(1, error.pivotIndex)
            assertEquals(diagonal, error.pivot)
        }
    }

    @Test
    fun `every policy rejects NaN pivots`() {
        for (policy in listOf(CholeskyPolicy.Strict, CholeskyPolicy.Regularize())) {
            val a = DenseMatrix.wrap(1, 1, doubleArrayOf(Double.NaN))

            assertFailsWith<NotPositiveDefinite> { a.cholesky(policy) }
        }
    }

    @Test
    fun `regularization bounds the column below a small pivot`() {
        for (pivot in listOf(-1.0, 0.0, 1e-12)) {
            val a = DenseMatrix.wrap(2, 2, doubleArrayOf(pivot, 3.0, 3.0, 2.0))

            val factor = a.cholesky(CholeskyPolicy.Regularize())

            assertContentEquals(doubleArrayOf(3.0, 1.0, 0.0, 1.0), factor.values)
        }
    }

    @Test
    fun `regularization floors a small uncoupled pivot`() {
        val a = DenseMatrix.wrap(1, 1, doubleArrayOf(1e-12))

        val factor = a.cholesky(CholeskyPolicy.Regularize())

        assertEquals(sqrt(1e-10), factor[0, 0])
    }

    @Test
    fun `rank one update represents the weighted outer product without changing its input`() {
        val factor = DenseMatrix.diagonal(3, 2.0).cholesky()
        val v = doubleArrayOf(1.0, -2.0, 3.0)

        factor.choleskyRankUpdate(v, 4.0)

        for (i in 0 until 3) {
            for (j in 0 until 3) {
                var actual = 0.0
                for (k in 0 until 3) actual += factor[i, k] * factor[j, k]
                val expected = (if (i == j) 2.0 else 0.0) + 4.0 * v[i] * v[j]
                assertEquals(expected, actual, 1e-12)
            }
        }
        assertContentEquals(doubleArrayOf(1.0, -2.0, 3.0), v)
    }

    @Test
    fun `zero rank update leaves the factor untouched`() {
        val factor = DenseMatrix.diagonal(2, 2.0).cholesky()
        val original = factor.values.copyOf()

        factor.choleskyRankUpdate(doubleArrayOf(Double.NaN, Double.NaN), 0.0)

        assertContentEquals(original, factor.values)
    }

    @Test
    fun `rank update avoids squaring overflow and underflow`() {
        for (magnitude in listOf(1e-200, 1e200)) {
            val factor = DenseMatrix.wrap(1, 1, doubleArrayOf(magnitude))

            factor.choleskyRankUpdate(doubleArrayOf(-magnitude), 1.0)

            assertTrue(factor[0, 0].isFinite())
            assertEquals(sqrt(2.0), factor[0, 0] / magnitude, 1e-14)
        }
    }

    @Test
    fun `solve allows the destination to be the right hand side`() {
        val factor = DenseMatrix.wrap(2, 2, doubleArrayOf(4.0, 2.0, 2.0, 5.0)).cholesky()
        val b = doubleArrayOf(8.0, 12.0)

        factor.choleskySolveInto(b, b)

        assertContentEquals(doubleArrayOf(1.0, 2.0), b)
    }

    @Test
    fun `solve into a separate destination preserves the right hand side`() {
        val factor = DenseMatrix.wrap(2, 2, doubleArrayOf(4.0, 2.0, 2.0, 5.0)).cholesky()
        val b = doubleArrayOf(8.0, 12.0)
        val out = doubleArrayOf(Double.NaN, Double.NaN)

        val solution = factor.choleskySolveInto(b, out)

        assertSame(out, solution)
        assertContentEquals(doubleArrayOf(1.0, 2.0), out)
        assertContentEquals(doubleArrayOf(8.0, 12.0), b)
    }

    @Test
    fun `inverse overwrites both triangles and preserves the factor`() {
        val factor = DenseMatrix.wrap(2, 2, doubleArrayOf(4.0, 2.0, 2.0, 5.0)).cholesky()
        val original = factor.values.copyOf()
        val out = DenseMatrix.wrap(2, 2, DoubleArray(4) { Double.NaN })

        repeat(2) { factor.choleskyInvertInto(out) }

        assertContentEquals(doubleArrayOf(0.3125, -0.125, -0.125, 0.25), out.values)
        assertContentEquals(original, factor.values)
    }

    @Test
    fun `inverse reconstructs identity across panel boundaries`() {
        for (n in listOf(64, 65, 127, 129)) {
            val matrix = DenseMatrix.diagonal(n, 4.0)
            for (i in 1 until n) {
                matrix[i, i - 1] = 1.0
                matrix[i - 1, i] = 1.0
            }
            val factor = matrix.cholesky()
            val inverse = factor.choleskyInverse()

            for (j in 0 until n) {
                for (i in 0 until n) {
                    var product = 4.0 * inverse[i, j]
                    if (i > 0) product += inverse[i - 1, j]
                    if (i + 1 < n) product += inverse[i + 1, j]
                    assertEquals(if (i == j) 1.0 else 0.0, product, 1e-12, "n=$n entry=$i,$j")
                }
            }
        }
    }

    @Test
    fun `panel inverse overwrites a reused destination with symmetric entries`() {
        val factor = DenseMatrix.diagonal(65, 2.0)
        factor[64, 0] = 1.0
        val out = DenseMatrix.wrap(65, 65, DoubleArray(65 * 65) { Double.NaN })

        repeat(2) {
            factor.choleskyInvertInto(out)

            for (j in 0 until 65) {
                for (i in 0 until 65) {
                    val expected = when {
                        i == 0 && j == 0 -> 0.3125
                        i == j -> 0.25
                        (i == 64 && j == 0) || (i == 0 && j == 64) -> -0.125
                        else -> 0.0
                    }
                    assertEquals(expected, out[i, j], 1e-15)
                }
            }
        }
    }

    @Test
    fun `inverse respects factor and destination matrix views`() {
        for (n in listOf(2, 65)) {
            val parent = DenseMatrix.wrap(n + 2, n + 2, DoubleArray((n + 2) * (n + 2)) { Double.NaN })
            val factor = parent.view(1, 1, n, n)
            for (j in 0 until n) {
                for (i in j until n) factor[i, j] = if (i == j) 2.0 else 0.0
            }
            factor[n - 1, 0] = 1.0
            val destination = DenseMatrix.wrap(n + 2, n + 2, DoubleArray((n + 2) * (n + 2)) { 7.0 })
            val out = destination.view(1, 1, n, n)

            factor.choleskyInvertInto(out)

            for (j in 0 until n + 2) {
                for (i in 0 until n + 2) {
                    val expected = when {
                        i == 0 || j == 0 || i == n + 1 || j == n + 1 -> 7.0
                        i == 1 && j == 1 -> 0.3125
                        i == j -> 0.25
                        (i == n && j == 1) || (i == 1 && j == n) -> -0.125
                        else -> 0.0
                    }
                    assertEquals(expected, destination[i, j], 1e-15)
                }
            }
        }
    }

    @Test
    fun `inverse rejects a destination sharing factor storage`() {
        val factor = DenseMatrix.diagonal(2, 1.0).cholesky()
        val alias = DenseMatrix.wrap(2, 2, factor.values)

        assertFailsWith<IllegalArgumentException> { factor.choleskyInvertInto(alias) }

        assertContentEquals(doubleArrayOf(1.0, 0.0, 0.0, 1.0), factor.values)
    }
}
