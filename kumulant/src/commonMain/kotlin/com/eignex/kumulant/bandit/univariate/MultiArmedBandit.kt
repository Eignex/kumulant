@file:OptIn(ExperimentalAtomicApi::class)

package com.eignex.kumulant.bandit.univariate

import com.eignex.kumulant.bandit.PerArmBandit
import com.eignex.kumulant.bandit.Scorable
import com.eignex.kumulant.bandit.UnivariateBandit
import com.eignex.kumulant.bandit.requireArmIndex
import com.eignex.kumulant.bandit.requireMergeSize
import com.eignex.kumulant.bandit.requireNbrArms
import com.eignex.kumulant.core.Concurrency
import com.eignex.kumulant.core.Restorable
import com.eignex.kumulant.core.Result
import com.eignex.kumulant.core.SeriesStat
import com.eignex.kumulant.core.StatState
import com.eignex.kumulant.core.requireState
import com.eignex.util.arrays.argMaxOf
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.concurrent.atomics.AtomicLong
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.random.Random

/** State of a [MultiArmedBandit]: the rounds chosen so far and each arm's accumulator state. */
@Serializable
@SerialName("MultiArmedState")
internal data class MultiArmedState(
    /** Rounds chosen so far, the position of the policy's exploration schedule. */
    val step: Long,
    val arms: List<StatState>,
) : StatState

/**
 * Univariate bandit with a fixed number of independent arms, each backed by a
 * kumulant [SeriesStat]; on every `choose` the bandit asks the [policy] to
 * score a fresh snapshot per arm and picks the argmax.
 *
 * The selection rule and the arm accumulator both live in [BanditPolicy], so
 * swapping Thompson sampling for UCB1 is a policy swap, not a bandit swap.
 *
 * **Use cases:** stationary multi-armed problems with scalar rewards; any
 * policy expressible as "score each arm independently, pick the max".
 *
 * **Arms:** indexless, `nbrArms` fixed at construction; each arm owns one
 * [SeriesStat] from `policy.createArm()`.
 *
 * **Memory:** O(nbrArms · arm-state); per-arm [SeriesStat] plus a shared
 * atomic step counter.
 *
 * **Choose:** O(nbrArms); one `policy.evaluate` per arm, argmax.
 *
 * **Update:** O(1) on the targeted arm, delegated to `policy.update`.
 *
 * **Randomness:** every `policy.evaluate` and `policy.update` receives the
 * caller-supplied [random]; reproducible under a fixed seed if the policy is.
 *
 * **Concurrency:** per-arm [SeriesStat]s are built with [concurrency]; under
 * [Concurrency.None] the bandit must have a single-threaded owner. The step
 * counter is an atomic so concurrent `choose`s see distinct `t` values;
 * racing `update`s on different arms never block. Cross-arm snapshot
 * consistency is best-effort; a concurrent update may interleave between
 * per-arm reads.
 */
class MultiArmedBandit<R : Result>(
    override val nbrArms: Int,
    /** Policy that owns the per-arm cumulators and the arm-selection rule. */
    val policy: BanditPolicy<R>,
    override val random: Random = Random.Default,
    /** Thread-safety mode of every per-arm accumulator. */
    val concurrency: Concurrency = Concurrency.None,
) : UnivariateBandit,
    PerArmBandit<R>,
    Scorable,
    Restorable {

    init {
        requireNbrArms(nbrArms)
    }

    private val step = AtomicLong(0L)
    private val arms: Array<SeriesStat<R>> = Array(nbrArms) {
        val arm = policy.createArm(concurrency)
        policy.addArm(arm.read(0L))
        arm
    }

    override fun choose(): Int {
        val t = step.addAndFetch(1L) - 1L
        return argMaxOf(nbrArms) { i -> policy.evaluate(arms[i].read(0L), t, random) }
    }

    override fun evaluate(armIndex: Int): Double {
        requireArmIndex(armIndex, nbrArms)
        return policy.evaluate(arms[armIndex].read(0L), step.load(), random)
    }

    override fun update(armIndex: Int, value: Double, weight: Double) {
        requireArmIndex(armIndex, nbrArms)
        policy.update(arms[armIndex], value, weight)
    }

    override fun snapshot(): List<R> = arms.map { it.read(0L) }

    override fun armResult(armIndex: Int): R {
        requireArmIndex(armIndex, nbrArms)
        return arms[armIndex].read(0L)
    }

    override fun merge(other: List<R>) {
        requireMergeSize(other.size, nbrArms)
        for (i in 0 until nbrArms) {
            val oldSnap = arms[i].read(0L)
            policy.removeArm(oldSnap)
            arms[i].merge(other[i])
            policy.addArm(arms[i].read(0L))
        }
    }

    override fun reset() {
        for (i in 0 until nbrArms) {
            policy.removeArm(arms[i].read(0L))
            arms[i] = policy.createArm(concurrency)
            policy.addArm(arms[i].read(0L))
        }
        step.store(0L)
    }

    override fun exportState(): StatState = MultiArmedState(step.load(), arms.map { it.exportState() })

    override fun validateState(state: StatState) {
        val restored = state.requireState<MultiArmedState>(this)
        require(restored.step >= 0L) { "step must be non-negative, got ${restored.step}" }
        require(restored.arms.size == nbrArms) {
            "MultiArmedBandit expected $nbrArms arm states, got ${restored.arms.size}"
        }
        for (i in 0 until nbrArms) arms[i].validateState(restored.arms[i])
    }

    // Policy counters such as UCB's total sample weight are sums over the arms, so they are
    // rebuilt from the restored arms as merge does rather than stored.
    override fun restoreState(state: StatState) {
        validateState(state)
        val restored = state as MultiArmedState
        for (i in 0 until nbrArms) {
            policy.removeArm(arms[i].read(0L))
            arms[i].restoreState(restored.arms[i])
            policy.addArm(arms[i].read(0L))
        }
        step.store(restored.step)
    }

    override fun create(random: Random): MultiArmedBandit<R> = MultiArmedBandit(
        nbrArms,
        policy.createPolicy(),
        random,
        concurrency,
    )

    /**
     * Live per-arm accumulator owned by this bandit. Exposed so callers can compose with
     * the stat ecosystem - e.g. inspect the running snapshot, plug into a
     * [com.eignex.kumulant.schema.runtime.StatGroup], or apply ops via the live-stat
     * extensions. Writes flow through the policy's
     * [BanditPolicy.update] (use [MultiArmedBandit.update] for that); the returned reference
     * is intended for read-side and composition, not for bypassing the policy.
     */
    fun armStat(armIndex: Int): SeriesStat<R> {
        requireArmIndex(armIndex, nbrArms)
        return arms[armIndex]
    }
}
