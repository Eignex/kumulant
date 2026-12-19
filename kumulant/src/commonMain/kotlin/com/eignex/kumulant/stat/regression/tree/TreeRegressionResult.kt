package com.eignex.kumulant.stat.regression.tree

import com.eignex.kumulant.core.Result
import com.eignex.kumulant.stat.summary.WeightedVarianceResult
import com.eignex.util.linalg.Vector
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * Immutable, **wire-portable** snapshot of a [RegressionTree] over a dense [Vector]
 * context. Carries the tree structure ([SerializableSplit] predicates + per-node
 * weighted-variance aggregates) so callers can route a context vector to its leaf without
 * reaching back into the live stat.
 *
 * Serialization is only meaningful for the [Vector] feature representation (the splits
 * must be wire-portable); trees grown over other [Split] row types use the live
 * [RegressionTree] directly and are not snapshotted to this type.
 *
 * The root's [WeightedVarianceResult] is exposed as the canonical scalar snapshot;
 * callers wanting context-specific predictions use [findLeaf] or [predict].
 */
@Serializable
@SerialName("TreeRegressionResult")
data class TreeRegressionResult(
    /** Root of the snapshot tree. */
    val root: TreeNodeResult,
) : Result {
    /** Walk to the leaf the context resolves to. */
    fun findLeaf(x: Vector): WeightedVarianceResult = root.findLeaf(x)

    /** Mean of the leaf the context resolves to. */
    fun predict(x: Vector): Double = findLeaf(x).mean

    /** Cumulative weight folded into the tree. */
    val totalWeights: Double get() = root.value.totalWeights

    /** Root aggregate mean (over every observation absorbed). */
    val rootMean: Double get() = root.value.mean
}

/** Snapshot of a single tree node; split or leaf. */
@Serializable
sealed interface TreeNodeResult {
    /** Aggregate over every observation routed through this node. */
    val value: WeightedVarianceResult

    /** Route [x] to the leaf this subtree assigns it to. */
    fun findLeaf(x: Vector): WeightedVarianceResult
}

/** Immutable split-node snapshot. */
@Serializable
@SerialName("TreeSplitResult")
data class TreeSplitResult(
    /** Routing predicate (wire-portable). */
    val split: SerializableSplit,
    /** Subtree taken when [split] is true. */
    val pos: TreeNodeResult,
    /** Subtree taken when [split] is false. */
    val neg: TreeNodeResult,
    override val value: WeightedVarianceResult,
) : TreeNodeResult {
    override fun findLeaf(x: Vector): WeightedVarianceResult =
        if (split.direction(x)) pos.findLeaf(x) else neg.findLeaf(x)
}

/** Immutable leaf-node snapshot. */
@Serializable
@SerialName("TreeLeafResult")
data class TreeLeafResult(override val value: WeightedVarianceResult) : TreeNodeResult {
    override fun findLeaf(x: Vector): WeightedVarianceResult = value
}

/**
 * Freeze a live [Vector] tree node into an immutable, serializable snapshot. Internal
 * split aggregates are derived from the snapshotted children so the wire format stays
 * stable even though live splits hold no arm.
 *
 * Snapshotting is `Vector`-only because the wire format requires [SerializableSplit];
 * a `Vector` tree is always grown from [SerializableSplit] candidates, so the cast on
 * each split is safe by construction.
 */
fun RegressionNode<Vector>.snapshot(): TreeNodeResult = when (this) {
    is RegressionSplitNode -> {
        val p = pos.snapshot()
        val n = neg.snapshot()
        val base = mergeWVR(p.value, n.value)
        val carry = carryover
        val value = if (carry != null) mergeWVR(base, carry.read(0L)) else base
        TreeSplitResult(split as SerializableSplit, p, n, value)
    }

    is RegressionLeafNode -> TreeLeafResult(arm.read(0L))
}

/**
 * Snapshot merge using only the immutable result. Mirrors [RegressionTree.merge] but the
 * "other" side is a [TreeNodeResult] tree-of-results rather than a live tree. `Vector`
 * only, for the same reason [snapshot] is.
 *
 * An extension rather than a member because it exists only at `Row = Vector`, which a member of a
 * generic class cannot be constrained to. The algorithm is [TreeGrowth.mergeSnapshot].
 */
fun RegressionTree<Vector>.mergeSnapshot(other: TreeNodeResult) {
    growth.mergeSnapshot(other, RegressionResultShape)
}

private object RegressionResultShape :
    TreeResultShape<Split<Vector>, TreeNodeResult, TreeSplitResult, WeightedVarianceResult> {
    override fun asSplitResult(node: TreeNodeResult): TreeSplitResult? = node as? TreeSplitResult

    override fun splitOf(node: TreeSplitResult): Split<Vector> = node.split

    override fun posOf(node: TreeSplitResult): TreeNodeResult = node.pos

    override fun negOf(node: TreeSplitResult): TreeNodeResult = node.neg

    override fun valueOf(node: TreeNodeResult): WeightedVarianceResult = node.value
}

internal fun RegressionTree<Vector>.exportState(): TreeState =
    TreeState(growth.exportRoot { it as SerializableSplit })

internal fun RegressionTree<Vector>.prepareRestore(state: TreeState): () -> Unit =
    growth.prepareRestore(state.root) { it }
