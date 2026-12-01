package com.roma.distr.service

import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.ProofChecker
import com.roma.distr.common.ProposalNumber
import com.roma.distr.common.Signer
import com.roma.distr.common.Transport
import com.roma.distr.common.toNumber
import com.roma.distr.grpc.Accept
import com.roma.distr.grpc.AcceptorRpcGrpcKt
import com.roma.distr.grpc.DecisionReply
import com.roma.distr.grpc.DecisionRequest
import com.roma.distr.grpc.LearnerRpcGrpcKt
import com.roma.distr.grpc.Payload
import com.roma.distr.grpc.Prepare
import com.roma.distr.grpc.ProposeReply
import com.roma.distr.grpc.SignedMessage
import com.roma.distr.proposer.ProposerFault
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

/**
 * Byzantine Paxos proposer.
 *
 * One attempt = one ballot (round, proposerId):
 *  1. send signed Prepare to all acceptors, keep the valid signed promises;
 *  2. with Q promises, pick the safe value (the highest certificate's value, or our own if none);
 *  3. send signed Accept(ballot, value, promises) to all acceptors; they check the proof themselves;
 *  4. wait for a learner to show a decision backed by Q signed votes.
 * If an attempt fails (rejections, timeouts, a faulty leader elsewhere), retry with a higher
 * ballot after a random backoff. Any proposer can do this, which is how leadership changes
 * when a leader is slow, crashed or Byzantine.
 */
class ProposerService(
    val id: Int,
    private val config: ClusterConfig,
    private val signer: Signer,
    private val fault: ProposerFault = ProposerFault.NONE,
    private val rpcTimeoutMs: Long = 1000,
    private val decisionTimeoutMs: Long = 1500,
    private val maxAttempts: Int = 20,
) {
    private val log = LoggerFactory.getLogger("Proposer-$id")
    private val checker = ProofChecker(config)
    private val highestRound = AtomicInteger(0)

    suspend fun propose(value: Int): ProposeReply {
        repeat(maxAttempts) { attempt ->
            fetchDecision()?.let { return decided(it) }

            val ballot = ProposalNumber(highestRound.incrementAndGet(), id)
            log.info("attempt {} with ballot {}", attempt + 1, ballot)

            val promises = phase1(ballot)
            if (promises.size >= config.quorum) {
                when (val safe = checker.safeValue(promises, ballot)) {
                    is ProofChecker.SafeValue.Invalid -> log.warn("ballot {}: {}", ballot, safe.reason)
                    else -> {
                        val v = if (safe is ProofChecker.SafeValue.Forced) safe.value else value
                        if (safe is ProofChecker.SafeValue.Forced) log.info("ballot {}: must re-propose {} from {}", ballot, v, safe.ballot)
                        phase2(ballot, v, promises)
                        awaitDecision()?.let { return decided(it) }
                    }
                }
            } else {
                log.info("ballot {}: only {} promises, need {}", ballot, promises.size, config.quorum)
            }
            delay(Random.nextLong(20, 100L * (attempt + 1)))
        }
        return ProposeReply.newBuilder().setDecided(false).setReason("no decision after $maxAttempts attempts").build()
    }

    private suspend fun phase1(ballot: ProposalNumber): List<SignedMessage> = coroutineScope {
        val prepare = signer.sign(Payload.newBuilder().setPrepare(Prepare.newBuilder().setBallot(ballot.toProto())).build())
        config.acceptors.map { (acceptorId, address) ->
            async {
                try {
                    val reply = acceptorStub(address).prepare(prepare)
                    if (!reply.ok) {
                        seen(reply.promised.round)
                        null
                    } else {
                        val promise = checker.openPromise(reply.promise, ballot)
                        // must be signed by the acceptor we asked, otherwise one node could replay others' promises
                        if (promise == null || reply.promise.senderId != acceptorId) {
                            log.warn("invalid promise from acceptor {}", acceptorId); null
                        } else reply.promise
                    }
                } catch (e: Exception) {
                    log.debug("prepare to {} failed: {}", acceptorId, e.message); null
                }
            }
        }.awaitAll().filterNotNull()
    }

    private suspend fun phase2(ballot: ProposalNumber, value: Int, promises: List<SignedMessage>) = coroutineScope {
        fun acceptFor(v: Int) = signer.sign(
            Payload.newBuilder().setAccept(
                Accept.newBuilder().setBallot(ballot.toProto()).setValue(v).addAllPromises(promises)
            ).build()
        )
        val honest = acceptFor(value)
        val other = if (fault == ProposerFault.EQUIVOCATE) acceptFor(value xor 0x5a5a5a5a) else honest
        if (fault == ProposerFault.EQUIVOCATE) log.info("EQUIVOCATING in {}: {} vs {}", ballot, value, value xor 0x5a5a5a5a)

        config.acceptors.entries.mapIndexed { i, (acceptorId, address) ->
            async {
                try {
                    val ack = acceptorStub(address).accept(if (i % 2 == 0) honest else other)
                    if (!ack.ok) {
                        if (ack.hasPromised()) seen(ack.promised.round)
                        log.info("acceptor {} rejected accept {}: {}", acceptorId, ballot, ack.reason)
                    }
                } catch (e: Exception) {
                    log.debug("accept to {} failed: {}", acceptorId, e.message)
                }
            }
        }.awaitAll()
    }

    private suspend fun awaitDecision(): DecisionReply? {
        val deadline = System.currentTimeMillis() + decisionTimeoutMs
        while (System.currentTimeMillis() < deadline) {
            fetchDecision()?.let { return it }
            delay(30)
        }
        return null
    }

    /** Asks the learners; a learner's answer is only trusted if its proof (Q signed votes) checks out. */
    suspend fun fetchDecision(): DecisionReply? {
        for (address in config.learners.values) {
            try {
                val d = LearnerRpcGrpcKt.LearnerRpcCoroutineStub(Transport.channel(address))
                    .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                    .getDecision(DecisionRequest.getDefaultInstance())
                if (d.decided && checker.isValidDecision(d)) return d
            } catch (e: Exception) {
                log.debug("learner {} unreachable: {}", address, e.message)
            }
        }
        return null
    }

    private fun decided(d: DecisionReply): ProposeReply {
        log.info("decided {} in ballot {}", d.value, d.ballot.toNumber())
        return ProposeReply.newBuilder().setDecided(true).setDecision(d).build()
    }

    private fun seen(round: Int) = highestRound.accumulateAndGet(round) { a, b -> maxOf(a, b) }

    private fun acceptorStub(address: String) =
        AcceptorRpcGrpcKt.AcceptorRpcCoroutineStub(Transport.channel(address))
            .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
}
