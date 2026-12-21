package com.eignex.kumulant.bandit

import com.eignex.kumulant.bandit.contextual.RegressionContextualBandit
import com.eignex.kumulant.bandit.univariate.MultiArmedBandit
import com.eignex.kumulant.bandit.univariate.NormalTS
import com.eignex.kumulant.bandit.univariate.RouletteWheelBandit
import com.eignex.kumulant.stat.regression.glm.BayesianRegressionStat
import com.eignex.kumulant.stat.regression.glm.MultivariateGaussian
import com.eignex.util.linalg.DenseVector
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

class BanditInterfaceTest {

    @Test
    fun `PerArmBandit snapshot length matches nbrArms across flavours`() {
        val bandits: List<PerArmBandit<*>> = listOf(
            MultiArmedBandit(nbrArms = 2, policy = NormalTS(), random = Random(1)),
            RouletteWheelBandit(nbrArms = 2),
            RegressionContextualBandit(
                nbrArms = 2,
                template = BayesianRegressionStat(featureSize = 1),
                posterior = MultivariateGaussian,
            ).apply { update(1, DenseVector.of(doubleArrayOf(1.0)), 2.0) },
        )
        for (b in bandits) {
            val snapshot = b.snapshot()
            assertEquals((b as Bandit).nbrArms, snapshot.size)
            for (arm in snapshot.indices) assertEquals(snapshot[arm], b.armResult(arm))
        }
    }

    @Test
    fun `Bandit reset returns to prior-seeded baseline`() {
        val mab = MultiArmedBandit(nbrArms = 2, policy = NormalTS(), random = Random(2))
        val prior = mab.snapshot()
        mab.update(0, 5.0)

        (mab as Bandit).reset()

        assertEquals(prior, mab.snapshot())
    }

    @Test
    fun `PerArmBandit create returns a fresh independent replica`() {
        val original = MultiArmedBandit(nbrArms = 2, policy = NormalTS(), random = Random(3))
        val prior = original.snapshot()
        original.update(0, 5.0)

        val copy = (original as PerArmBandit<*>).create(original.random)

        assertEquals(prior, copy.snapshot())
        assertNotEquals(prior, original.snapshot())
    }
}
