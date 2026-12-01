package com.roma.distr.it

import com.roma.distr.acceptor.AcceptorFault
import com.roma.distr.common.ProposalNumber
import com.roma.distr.grpc.Accept
import com.roma.distr.grpc.Certificate
import com.roma.distr.grpc.Echo
import com.roma.distr.grpc.Payload
import com.roma.distr.grpc.Prepare
import com.roma.distr.grpc.Promise
import com.roma.distr.grpc.SignedMessage
import com.roma.distr.proposer.ProposerFault
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ByzantinePaxosTest {

    /** All proposers and learners must end with the same value, backed by a valid proof. */
    private suspend fun assertAgreement(c: Cluster, results: List<Int>, proposed: Set<Int>) {
        assertTrue(results.toSet().size == 1, "proposers returned different values: $results")
        val v = results.first()
        assertTrue(v in proposed, "decided $v which nobody proposed")
        delay(300) // let the remaining votes reach every learner
        for ((id, l) in c.learners) {
            assertNull(l.safetyViolation, "learner $id saw a safety violation")
            val d = l.getDecision()
            assertTrue(d.decided, "learner $id did not learn")
            assertEquals(v, d.value, "learner $id learned another value")
        }
    }

    private fun proposeAll(c: Cluster, values: Map<Int, Int>): List<Int> = runBlocking {
        values.map { (pid, v) -> async { c.proposers.getValue(pid).propose(v) } }.map {
            val r = it.await()
            assertTrue(r.decided, "proposer gave up: ${r.reason}")
            r.decision.value
        }
    }

    @Test
    fun `honest cluster - concurrent proposers agree`() = runBlocking {
        Cluster(f = 1).use { c ->
            val res = proposeAll(c, mapOf(101 to 10, 102 to 20))
            assertAgreement(c, res, setOf(10, 20))
        }
    }

    @Test
    fun `a later proposer must keep the value already chosen`() = runBlocking {
        Cluster(f = 1).use { c ->
            val first = proposeAll(c, mapOf(101 to 1))
            val second = proposeAll(c, mapOf(102 to 2))
            assertEquals(listOf(1), first)
            assertEquals(listOf(1), second)
        }
    }

    @Test
    fun `f = 1 - decides with one crashed acceptor`() = runBlocking {
        Cluster(f = 1, acceptorFaults = mapOf(4 to AcceptorFault.SILENT)).use { c ->
            val res = proposeAll(c, mapOf(101 to 7, 102 to 8))
            assertAgreement(c, res, setOf(7, 8))
        }
    }

    @Test
    fun `f = 1 - one Byzantine acceptor cannot break agreement`() = runBlocking {
        for (bad in 1..4) {
            Cluster(f = 1, acceptorFaults = mapOf(bad to AcceptorFault.BYZANTINE)).use { c ->
                val res = proposeAll(c, mapOf(101 to 100, 102 to 200))
                assertAgreement(c, res, setOf(100, 200))
            }
        }
    }

    @Test
    fun `f = 2 - two Byzantine acceptors out of seven`() = runBlocking {
        Cluster(f = 2, acceptorFaults = mapOf(2 to AcceptorFault.BYZANTINE, 5 to AcceptorFault.BYZANTINE)).use { c ->
            assertEquals(7, c.config.n)
            assertEquals(5, c.config.quorum)
            val res = proposeAll(c, mapOf(101 to 3, 102 to 4))
            assertAgreement(c, res, setOf(3, 4))
        }
    }

    @Test
    fun `equivocating leader cannot get two values chosen`() = runBlocking {
        Cluster(
            f = 1,
            acceptorFaults = mapOf(4 to AcceptorFault.BYZANTINE),
            proposerFaults = mapOf(101 to ProposerFault.EQUIVOCATE),
        ).use { c ->
            // the equivocating leader may or may not get one of its values through;
            // the honest proposer must end with the same decision either way
            val bad = runBlocking { c.proposers.getValue(101).propose(55) }
            val good = proposeAll(c, mapOf(102 to 66))
            if (bad.decided) assertEquals(bad.decision.value, good.single())
            c.learners.values.forEach { assertNull(it.safetyViolation) }
            assertAgreement(c, good, setOf(55, 55 xor 0x5a5a5a5a, 66))
        }
    }

    @Test
    fun `acceptor keeps its promise - old ballot is rejected (bug 1_1)`() = runBlocking {
        Cluster(f = 1).use { c ->
            val acc = c.acceptors.getValue(1)
            val low = ProposalNumber(1, 101)
            val high = ProposalNumber(5, 102)
            assertTrue(acc.prepare(prepare(c, low)).ok)
            assertTrue(acc.prepare(prepare(c, high)).ok)
            val again = acc.prepare(prepare(c, low))
            assertFalse(again.ok, "acceptor must not promise a lower ballot again")
            assertEquals(high.toProto(), again.promised)

            // an Accept for the low ballot, even with a full set of promises, must be rejected
            val promises = (1..3).map { promise(c, it, low) }
            val ack = acc.accept(accept(c, low, 9, promises))
            assertFalse(ack.ok)
        }
    }

    @Test
    fun `accept without enough valid promises is rejected`() = runBlocking {
        Cluster(f = 1).use { c ->
            val b = ProposalNumber(1, 101)
            val acc = c.acceptors.getValue(1)
            // two genuine promises plus one forged with the wrong key
            val forged = c.signer(2).sign(Payload.newBuilder().setPromise(Promise.newBuilder().setBallot(b.toProto())).build())
                .toBuilder().setSenderId(3).build()
            val ack = acc.accept(accept(c, b, 1, listOf(promise(c, 1, b), promise(c, 2, b), forged)))
            assertFalse(ack.ok, "forged promise must not count")
            // duplicates from the same acceptor do not count twice either
            val dup = acc.accept(accept(c, b, 1, listOf(promise(c, 1, b), promise(c, 1, b), promise(c, 2, b))))
            assertFalse(dup.ok)
        }
    }

    @Test
    fun `accept must carry the value of the highest certificate`() = runBlocking {
        Cluster(f = 1).use { c ->
            val old = ProposalNumber(1, 101)
            val cert = Certificate.newBuilder().setBallot(old.toProto()).setValue(42)
                .addAllEchoes((1..3).map { echo(c, it, old, 42) }).build()
            val b = ProposalNumber(2, 102)
            val withVote = c.signer(1).sign(Payload.newBuilder().setPromise(
                Promise.newBuilder().setBallot(b.toProto()).setHasVote(true).setLastVote(cert)).build())
            val promises = listOf(withVote, promise(c, 2, b), promise(c, 3, b))

            val acc = c.acceptors.getValue(4)
            assertFalse(acc.accept(accept(c, b, 7, promises)).ok, "a leader must not overwrite a certified value")
            assertTrue(acc.accept(accept(c, b, 42, promises)).ok)

            // a certificate with only f+1 echoes is not a certificate
            val weak = cert.toBuilder().clearEchoes().addAllEchoes((1..2).map { echo(c, it, old, 42) }).build()
            val fake = c.signer(1).sign(Payload.newBuilder().setPromise(
                Promise.newBuilder().setBallot(b.toProto()).setHasVote(true).setLastVote(weak)).build())
            assertFalse(c.acceptors.getValue(3).accept(accept(c, b, 42, listOf(fake, promise(c, 2, b), promise(c, 3, b)))).ok)
        }
    }

    @Test
    fun `messages from the wrong role or with a bad signature are ignored`() = runBlocking {
        Cluster(f = 1).use { c ->
            val acc = c.acceptors.getValue(1)
            val b = ProposalNumber(1, 101)
            // an acceptor pretending to be a proposer
            val byAcceptor = c.signer(2).sign(Payload.newBuilder().setPrepare(Prepare.newBuilder().setBallot(b.toProto())).build())
            assertFalse(acc.prepare(byAcceptor).ok)
            // proposer 102 using proposer 101's ballot
            val stolen = c.signer(102).sign(Payload.newBuilder().setPrepare(Prepare.newBuilder().setBallot(b.toProto())).build())
            assertFalse(acc.prepare(stolen).ok)
            // tampered payload
            val tampered = prepare(c, b).toBuilder().setPayload(prepare(c, ProposalNumber(9, 101)).payload).build()
            assertFalse(acc.prepare(tampered).ok)
        }
    }

    @Test
    fun `acceptor state survives a crash`(@TempDir dir: Path) = runBlocking {
        Cluster(f = 1, stateDir = dir).use { c ->
            val high = ProposalNumber(7, 102)
            assertTrue(c.acceptors.getValue(1).prepare(prepare(c, high)).ok)
            c.crashAcceptor(1)
            c.startAcceptor(1)
            val reply = c.acceptors.getValue(1).prepare(prepare(c, ProposalNumber(3, 101)))
            assertFalse(reply.ok, "restarted acceptor forgot its promise")
            assertEquals(high.toProto(), reply.promised)
        }
    }

    // ------------------------------------------------------------ helpers

    private fun prepare(c: Cluster, b: ProposalNumber): SignedMessage =
        c.signer(b.proposerId).sign(Payload.newBuilder().setPrepare(Prepare.newBuilder().setBallot(b.toProto())).build())

    private fun promise(c: Cluster, acceptor: Int, b: ProposalNumber): SignedMessage =
        c.signer(acceptor).sign(Payload.newBuilder().setPromise(Promise.newBuilder().setBallot(b.toProto())).build())

    private fun echo(c: Cluster, acceptor: Int, b: ProposalNumber, v: Int): SignedMessage =
        c.signer(acceptor).sign(Payload.newBuilder().setEcho(Echo.newBuilder().setBallot(b.toProto()).setValue(v)).build())

    private fun accept(c: Cluster, b: ProposalNumber, v: Int, promises: List<SignedMessage>): SignedMessage =
        c.signer(b.proposerId).sign(Payload.newBuilder().setAccept(
            Accept.newBuilder().setBallot(b.toProto()).setValue(v).addAllPromises(promises)).build())
}
