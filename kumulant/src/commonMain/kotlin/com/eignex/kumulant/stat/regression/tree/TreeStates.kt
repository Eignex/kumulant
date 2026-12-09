package com.eignex.kumulant.stat.regression.tree

import com.eignex.kumulant.core.StatState
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** State of a Hoeffding tree: its nodes with every arm's state and the split evidence of its leaves. */
@Serializable
@SerialName("TreeState")
internal data class TreeState(val root: TreeNodeState) : StatState

/** A node of a [TreeState]. */
@Serializable
internal sealed interface TreeNodeState

/** A split node, with the arm that holds what its leaf saw before it split. */
@Serializable
@SerialName("split")
internal data class TreeSplitState(
    val split: SerializableSplit,
    val pos: TreeNodeState,
    val neg: TreeNodeState,
    val carryover: StatState? = null,
) : TreeNodeState

/** A leaf; [audit] is null for a leaf that can no longer split. */
@Serializable
@SerialName("leaf")
internal data class TreeLeafState(val arm: StatState, val audit: TreeAuditState? = null) : TreeNodeState

/** Split evidence of a leaf that may still split. */
@Serializable
internal data class TreeAuditState(
    /** Indices of the leaf's candidates in the tree's split candidates. */
    val candidates: List<Int>,
    /** Arm state of each candidate's positive side. */
    val pos: List<StatState>,
    /** Arm state of each candidate's negative side. */
    val neg: List<StatState>,
    /** Updates since the leaf last checked for a split. */
    val ticks: Long,
)
