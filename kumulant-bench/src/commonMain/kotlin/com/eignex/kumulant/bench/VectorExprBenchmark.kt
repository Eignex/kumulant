package com.eignex.kumulant.bench

import com.eignex.util.linalg.DenseVector
import com.eignex.koblas.KoblasEngine
import com.eignex.util.linalg.SparseVector
import com.eignex.util.linalg.Vector
import com.eignex.kumulant.schema.expr.ScalarExpr
import com.eignex.kumulant.schema.expr.V
import com.eignex.kumulant.schema.expr.VFoldOp
import com.eignex.kumulant.schema.expr.eval
import com.eignex.kumulant.schema.expr.gt
import com.eignex.kumulant.schema.expr.plus
import com.eignex.kumulant.schema.expr.vDot
import com.eignex.kumulant.schema.expr.vFold
import com.eignex.kumulant.schema.expr.vectorOf
import kotlinx.benchmark.Benchmark
import kotlinx.benchmark.Param
import kotlinx.benchmark.Scope
import kotlinx.benchmark.Setup
import kotlinx.benchmark.State

@State(Scope.Benchmark)
open class VectorExprBenchmark {
    @Param("8", "32", "128", "512")
    var featureSize: Int = 8

    @Param("1", "10", "100")
    var densityPercent: Int = 1

    @Param("dense", "sparse", "strided", "custom")
    lateinit var representation: String

    private lateinit var input: Vector
    private val scalar = V(0) + V(1)
    private val predicate = V(0) gt 0.0
    private val vector = vectorOf(V(0), V(1))
    private val sum = vFold(VFoldOp.Sum)
    private val mean = vFold(VFoldOp.Mean)
    private val minimum = vFold(VFoldOp.Min)
    private val maximum = vFold(VFoldOp.Max)
    private val norm2 = vFold(VFoldOp.Norm2)
    private lateinit var dot: ScalarExpr
    private lateinit var scalarDotCall: () -> Double

    @Setup
    fun setup() {
        val values = DoubleArray(featureSize) { if (it % 3 == 0) 1.0 else 0.0 }
        input = when (representation) {
            "dense" -> DenseVector.of(values)
            "sparse" -> {
                val nnz = (featureSize * densityPercent / 100).coerceAtLeast(1)
                SparseVector.of(featureSize, IntArray(nnz) { it * featureSize / nnz }, DoubleArray(nnz) { 1.0 })
            }
            "strided" -> DenseVector.wrap(DoubleArray(featureSize * 2) { values[it / 2] }, 0, featureSize, 2)
            else -> CustomVector(values)
        }
        val weights = DoubleArray(featureSize) { if (it % 2 == 0) 1.0 else -1.0 }
        dot = vDot(*weights)
        val engine = KoblasEngine.scalar
        scalarDotCall = when (val source = input) {
            is DenseVector -> {
                { engine.dot(featureSize, weights, source.values, yOffset = source.offset, yStride = source.stride) }
            }
            is SparseVector -> {
                {
                    var sum = 0.0
                    val indices = source.indices
                    val sparseValues = source.values
                    for (k in 0 until source.nnz) sum += weights[indices[k]] * sparseValues[k]
                    sum
                }
            }
            else -> source.toDoubleArray().let { features ->
                { engine.dot(featureSize, weights, features) }
            }
        }
    }

    @Benchmark fun scalar(): Double = scalar.eval(v = input)

    @Benchmark fun predicate(): Boolean = predicate.eval(v = input)

    @Benchmark fun vector(): DoubleArray = vector.eval(v = input)

    @Benchmark fun sum(): Double = sum.eval(v = input)

    @Benchmark fun mean(): Double = mean.eval(v = input)

    @Benchmark fun minimum(): Double = minimum.eval(v = input)

    @Benchmark fun maximum(): Double = maximum.eval(v = input)

    @Benchmark fun norm2(): Double = norm2.eval(v = input)

    @Benchmark fun dot(): Double = dot.eval(v = input)

    @Benchmark fun scalarDot(): Double = scalarDotCall()

    @Benchmark fun materializedScalar(): Double = scalar.eval(0.0, 0.0, input.toDoubleArray())

    @Benchmark fun materializedPredicate(): Boolean = predicate.eval(0.0, 0.0, input.toDoubleArray())

    @Benchmark fun materializedVector(): DoubleArray = vector.eval(0.0, 0.0, input.toDoubleArray())

    private class CustomVector(private val values: DoubleArray) : Vector {
        override val size: Int get() = values.size
        override fun get(index: Int): Double = values[index]
        override fun set(index: Int, value: Double) {
            values[index] = value
        }
        override fun toDoubleArray(): DoubleArray = values.copyOf()
    }
}
