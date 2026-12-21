package com.eignex.kumulant.bandit.univariate

import com.eignex.kumulant.core.Concurrency
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class MultiArmedBanditTest {

    @Test
    fun `inert feedback leaves the exploration bonus unchanged`() {
        for (weight in listOf(0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            val bandit = MultiArmedBandit(2, UCB1())
            val before = bandit.evaluate(1)

            bandit.update(0, 1.0, weight)

            assertEquals(before, bandit.evaluate(1), "weight=$weight")
        }
    }

    @Test
    fun `armResult matches snapshot at index`() {
        val mab = MultiArmedBandit(nbrArms = 3, policy = BetaBernoulliTS(), random = Random(0))
        mab.update(0, 1.0)
        mab.update(1, 1.0)
        mab.update(2, 0.0)
        val snap = mab.snapshot()
        for (i in 0 until 3) assertEquals(snap[i], mab.armResult(i))
    }

    @Test
    fun `evaluate returns a finite score for each arm`() {
        val mab = MultiArmedBandit(nbrArms = 4, policy = BetaBernoulliTS(), random = Random(1))
        mab.update(0, 1.0)
        mab.update(1, 0.0)
        mab.update(2, 1.0)
        mab.update(3, 0.0)
        for (i in 0 until 4) {
            val s = mab.evaluate(i)
            assertTrue(s.isFinite(), "arm $i score=$s not finite")
        }
    }

    @Test
    fun `evaluate does not mutate arm state`() {
        val mab = MultiArmedBandit(nbrArms = 3, policy = BetaBernoulliTS(), random = Random(42))
        mab.update(0, 1.0)
        mab.update(1, 1.0)
        mab.update(2, 0.0)
        val before = mab.snapshot()
        repeat(50) { i -> mab.evaluate(i % 3) }
        val after = mab.snapshot()
        assertEquals(before, after)
    }

    @Test
    fun `merge per-arm folds another bandit's snapshot through the policy`() {
        val a = MultiArmedBandit(nbrArms = 2, policy = BetaBernoulliTS(), random = Random(1))
        val b = MultiArmedBandit(nbrArms = 2, policy = BetaBernoulliTS(), random = Random(2))
        repeat(40) {
            a.update(0, 1.0)
            a.update(1, 0.0)
        }
        repeat(40) {
            b.update(0, 1.0)
            b.update(1, 0.0)
        }
        val before = a.armResult(0).trials
        a.merge(b.snapshot())
        val after = a.armResult(0).trials
        assertTrue(after > before, "merged trials should exceed pre-merge: $before -> $after")
    }

    @Test
    fun `merge rejects nbrArms mismatch`() {
        val mab = MultiArmedBandit(nbrArms = 2, policy = BetaBernoulliTS())
        val wrongSize = MultiArmedBandit(nbrArms = 3, policy = BetaBernoulliTS()).snapshot()
        assertFailsWith<IllegalArgumentException> { mab.merge(wrongSize) }
    }

    @Test
    fun `reset rebuilds per-arm stats to prior baseline`() {
        val mab = MultiArmedBandit(nbrArms = 2, policy = BetaBernoulliTS(2.0, 5.0), random = Random(0))
        repeat(50) { mab.update(0, 1.0) }
        val before = mab.armResult(0).trials
        mab.reset()
        val after = mab.armResult(0).trials
        assertEquals(7.0, after, 1e-9)
        assertTrue(before > after, "reset shrank trials: $before -> $after")
    }

    @Test
    fun `create returns a fresh bandit with the same configuration`() {
        val original = MultiArmedBandit(nbrArms = 3, policy = BetaBernoulliTS(), random = Random(0))
        repeat(30) { original.update(0, 1.0) }
        val fresh = original.create(original.random)
        assertEquals(3, fresh.snapshot().size)
        val freshTrials = fresh.armResult(0).trials
        val origTrials = original.armResult(0).trials
        assertTrue(origTrials > freshTrials)
    }

    @Test
    fun `create yields a replica whose updates leave the parent score alone`() {
        val parent = MultiArmedBandit(nbrArms = 3, policy = UCB1(), random = Random(3))
        for (i in 0 until 3) parent.update(i, 1.0)
        val before = parent.evaluate(0)
        val child = parent.create(Random(4))
        repeat(100) { child.update(0, 1.0) }
        assertEquals(before, parent.evaluate(0))
    }

    @Test
    fun `a log-normal arm poisoned by a zero reward loses to a healthy arm`() {
        val mab = MultiArmedBandit(nbrArms = 2, policy = LogNormalTS(), random = Random(0))
        mab.update(0, 0.0)
        mab.update(1, 1.0)
        assertEquals(1, mab.choose())
    }

    @Test
    fun `merging a fresh replica keeps a single copy of the arm prior`() {
        val bandit = MultiArmedBandit(1, ThompsonSampling(BernoulliArm(50.0, 50.0), BetaPosterior), Random(0))

        bandit.merge(bandit.create(Random(1)).snapshot())

        assertEquals(100.0, bandit.armResult(0).trials)
    }

    @Test
    fun `create keeps the arm concurrency`() {
        val bandit = MultiArmedBandit(2, NormalTS(), Random(0), Concurrency.Relaxed)

        val replica = bandit.create(Random(1))

        assertEquals(Concurrency.Relaxed, replica.concurrency)
    }
}
