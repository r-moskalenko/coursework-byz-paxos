package com.roma.distr.common

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class ClusterConfigTest {
    private fun cfg(f: Int, n: Int): ClusterConfig {
        val a = (1..n).associateWith { "localhost:${7000 + it}" }
        val ids = a.keys + 101 + 201
        return ClusterConfig(f, a, mapOf(101 to "localhost:7101"), mapOf(201 to "localhost:7201"),
            ids.associateWith { Crypto.generateKeyPair().public })
    }

    @Test
    fun `quorum is 2f+1 when N = 3f+1`() {
        for (f in 0..3) assertEquals(2 * f + 1, cfg(f, 3 * f + 1).quorum)
    }

    @Test
    fun `quorums intersect in at least f+1 acceptors`() {
        for (f in 0..3) for (n in 3 * f + 1..3 * f + 4) {
            val q = cfg(f, n).quorum
            assert(2 * q - n >= f + 1) { "f=$f n=$n q=$q" }
            assert(n - f >= q) { "a quorum of correct acceptors must exist: f=$f n=$n q=$q" }
        }
    }

    @Test
    fun `rejects too few acceptors`() {
        assertFailsWith<IllegalArgumentException> { cfg(1, 3) }
    }

    @Test
    fun `ballots order by round then proposer`() {
        assert(ProposalNumber(2, 1) > ProposalNumber(1, 9))
        assert(ProposalNumber(1, 2) > ProposalNumber(1, 1))
        assert(ProposalNumber(1, 1) > ProposalNumber.ZERO)
    }
}
