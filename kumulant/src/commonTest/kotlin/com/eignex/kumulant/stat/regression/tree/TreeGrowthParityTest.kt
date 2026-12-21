package com.eignex.kumulant.stat.regression.tree

import com.eignex.kumulant.feat
import com.eignex.util.linalg.Vector
import kotlin.test.Test
import kotlin.test.assertEquals

// For binary targets, variance is half the Gini impurity, so candidate rankings must agree.
class TreeGrowthParityTest {

    private val rows = listOf(
        feat(1.0, 0.0) to 1,
        feat(1.0, 0.0) to 1,
        feat(0.0, 0.0) to 0,
        feat(0.0, 1.0) to 1,
    )

    private val candidates = listOf(ThresholdSplit(0, 0.5), ThresholdSplit(1, 0.5))

    private fun regressionStructure(node: RegressionNode<Vector>): String = when (node) {
        is RegressionSplitNode -> "(${node.split} ? ${regressionStructure(node.pos)}" +
            " : ${regressionStructure(node.neg)})"

        is RegressionLeafNode -> "leaf"
    }

    private fun classificationStructure(node: ClassificationNode): String = when (node) {
        is ClassificationSplitNode -> "(${node.split} ? ${classificationStructure(node.pos)}" +
            " : ${classificationStructure(node.neg)})"

        is ClassificationLeafNode -> "leaf"
    }

    private fun grownPair(observations: Int): Pair<RegressionTree<Vector>, ClassificationTree> {
        val regression = RegressionTree<Vector>(splitCandidates = candidates, randomSeed = 7)
        val classification = ClassificationTree(
            numClasses = 2,
            splitCandidates = candidates,
            randomSeed = 7,
        )
        repeat(observations) {
            val (row, label) = rows[it % rows.size]
            regression.update(row, label.toDouble())
            classification.update(row, label)
        }
        return regression to classification
    }

    @Test
    fun `both trees grow the same shape from the same stream`() {
        val (regression, classification) = grownPair(observations = 4000)

        assertEquals(5, regression.nodeCount, "regression shape:\n${regression.prettyPrint()}")
        assertEquals(
            regression.nodeCount,
            classification.nodeCount,
            listOf(
                "regression:",
                regression.prettyPrint(),
                "classification:",
                classification.prettyPrint(),
            ).joinToString("\n"),
        )
        assertEquals(
            regressionStructure(regression.rootNode()),
            classificationStructure(classification.rootNode()),
            "the two engines chose different splits",
        )
        assertEquals(4000.0, regression.rootSnapshot().totalWeights, 1e-9)
        assertEquals(4000.0, classification.rootSnapshot().totalWeights, 1e-9)
    }

    @Test
    fun `neither tree splits while the candidates carry no signal`() {
        val regression = RegressionTree<Vector>(splitCandidates = candidates, randomSeed = 7)
        val classification = ClassificationTree(numClasses = 2, splitCandidates = candidates, randomSeed = 7)
        repeat(500) {
            val row = rows[it % rows.size].first
            regression.update(row, 1.0)
            classification.update(row, 1)
        }
        assertEquals(1, regression.nodeCount)
        assertEquals(1, classification.nodeCount)
    }

    @Test
    fun `snapshot merge into a fresh tree reproduces the grown shape on both sides`() {
        val (regression, classification) = grownPair(observations = 4000)

        val freshRegression = RegressionTree<Vector>(splitCandidates = candidates, randomSeed = 9)
        freshRegression.mergeSnapshot(regression.rootNode().snapshot())

        val freshClassification = ClassificationTree(numClasses = 2, splitCandidates = candidates, randomSeed = 9)
        freshClassification.mergeSnapshot(classification.rootNode().snapshot())

        assertEquals(regression.nodeCount, freshRegression.nodeCount)
        assertEquals(classification.nodeCount, freshClassification.nodeCount)
        assertEquals(
            regressionStructure(freshRegression.rootNode()),
            classificationStructure(freshClassification.rootNode()),
        )
        assertEquals(4000.0, freshRegression.rootSnapshot().totalWeights, 1e-9)
        assertEquals(4000.0, freshClassification.rootSnapshot().totalWeights, 1e-9)
    }
}
