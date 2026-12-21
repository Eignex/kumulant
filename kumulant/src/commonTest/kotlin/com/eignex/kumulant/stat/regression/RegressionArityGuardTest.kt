package com.eignex.kumulant.stat.regression

import com.eignex.kumulant.core.RegressionStat
import com.eignex.kumulant.stat.regression.glm.BayesianRegressionStat
import com.eignex.kumulant.stat.regression.glm.DiagonalRegressionStat
import com.eignex.kumulant.stat.regression.glm.StochasticRegressionStat
import com.eignex.kumulant.stat.regression.tree.DecisionTreeClassifierStat
import com.eignex.kumulant.stat.regression.tree.DecisionTreeRegressionStat
import com.eignex.kumulant.stat.regression.tree.RandomForestClassifierStat
import com.eignex.kumulant.stat.regression.tree.RandomForestRegressionStat
import com.eignex.kumulant.stat.regression.tree.ThresholdSplit
import com.eignex.util.linalg.DenseVector
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

private const val FEATURES = 3

class RegressionArityGuardTest {

    private val splits = listOf(ThresholdSplit(featureIndex = 0, threshold = 0.5))

    private val stats: List<Pair<String, RegressionStat<*>>> = listOf(
        "StochasticRegression" to StochasticRegressionStat(featureSize = FEATURES),
        "DiagonalRegression" to DiagonalRegressionStat(featureSize = FEATURES),
        "BayesianRegression" to BayesianRegressionStat(featureSize = FEATURES),
        "SoftmaxRegression" to SoftmaxRegressionStat(featureSize = FEATURES, numClasses = 2),
        "GaussianNaiveBayes" to GaussianNaiveBayesStat(featureSize = FEATURES, numClasses = 2),
        "DecisionTreeRegression" to DecisionTreeRegressionStat(FEATURES, splits),
        "DecisionTreeClassifier" to DecisionTreeClassifierStat(FEATURES, numClasses = 2, splitCandidates = splits),
        "RandomForestRegression" to RandomForestRegressionStat(FEATURES, splits, nbrTrees = 2),
        "RandomForestClassifier" to RandomForestClassifierStat(FEATURES, numClasses = 2, splitCandidates = splits),
    )

    @Test
    fun `every regression stat rejects a wrong-arity vector with the actual and expected sizes`() {
        for ((name, stat) in stats) {
            stat.update(DenseVector.of(DoubleArray(FEATURES) { 1.0 }), 1.0)
            for (size in listOf(FEATURES - 1, FEATURES + 1)) {
                val x = DenseVector.of(DoubleArray(size) { 1.0 })

                val error = assertFailsWith<IllegalArgumentException>("$name size=$size") { stat.update(x, 1.0) }

                val message = error.message.orEmpty()
                assertTrue("x.size=$size" in message, "$name did not report the size it got: $message")
                assertTrue("expected $FEATURES" in message, "$name did not report the size it wanted: $message")
            }
        }
    }
}
