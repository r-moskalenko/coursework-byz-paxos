package com.roma.distr.service

import com.roma.distr.acceptor.AcceptorFault
import com.roma.distr.acceptor.AcceptorStateStore
import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.Outbox
import com.roma.distr.common.ProofChecker
import com.roma.distr.common.ProposalNumber
import com.roma.distr.common.Role
import com.roma.distr.common.Signer
import com.roma.distr.common.Verifier
import com.roma.distr.common.toNumber
import com.roma.distr.grpc.Ack
import com.roma.distr.grpc.Accepted
import com.roma.distr.grpc.AcceptorState
import com.roma.distr.grpc.Certificate
import com.roma.distr.grpc.Echo
import com.roma.distr.grpc.Payload
import com.roma.distr.grpc.PrepareReply
import com.roma.distr.grpc.Promise
import com.roma.distr.grpc.SignedMessage
import io.grpc.Status
import io.grpc.StatusException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import kotlin.random.Random

/**
 * Byzantine Paxos acceptor.
 *
 * Fixes compared with the first version:
 *  - prepare() now records the promise (it used to answer without remembering it);
 *  - promised ballot and accepted vote are separate fields;
 *  - the promise reports the last vote (as a signed certificate) so proposers adopt it;
 *  - prepare() and accept() run under the same mutex;
 *  - state is persisted before replying.
 *
 * Byzantine additions:
 *  - every message is signature-checked and must come from a node with the right role;
 *  - an Accept is only taken if it carries Q signed promises showing its value is safe;
 *  - before voting, acceptors exchange signed Echo messages and vote (2b) only after
 *    Q matching echoes, so an equivocating proposer cannot get two values voted in one ballot.
 */
class AcceptorService(
    val id: Int,
    private val config: ClusterConfig,
    private val signer: Signer,
    private val store: AcceptorStateStore,
    private val fault: AcceptorFault = AcceptorFault.NONE,
) {
    private val log = LoggerFactory.getLogger("Acceptor-$id")
    private val verifier = Verifier(config)
    private val checker = ProofChecker(config)
    private val outbox = Outbox(config)
    private val mutex = Mutex()

    private var state: AcceptorState = store.load()

    /** Echoes received: ballot -> sender -> signed echo (one per sender per ballot). */
    private val echoes = HashMap<ProposalNumber, HashMap<Int, Pair<Int, SignedMessage>>>()
    private val voted = HashSet<ProposalNumber>()

    private val promised get() = if (state.hasPromised()) state.promised.toNumber() else ProposalNumber.ZERO
    private val echoed get() = if (state.hasEchoed()) state.echoed.toNumber() else ProposalNumber.ZERO

    init {
        require(config.roleOf(id) == Role.ACCEPTOR) { "node $id is not an acceptor" }
    }

    // ---------------------------------------------------------------- phase 1

    suspend fun prepare(msg: SignedMessage): PrepareReply {
        failIfSilent()
        val payload = verifier.open(msg, Role.PROPOSER)
        if (payload == null || payload.bodyCase != Payload.BodyCase.PREPARE) return rejectPrepare("bad signature or message")
        val ballot = payload.prepare.ballot.toNumber()
        if (ballot.proposerId != msg.senderId) return rejectPrepare("ballot $ballot not owned by ${msg.senderId}")

        if (fault == AcceptorFault.BYZANTINE) {
            // Lies: promises anything and hides its vote. It cannot forge a certificate.
            return promiseReply(ballot, null)
        }

        return mutex.withLock {
            if (ballot >= promised) {
                state = state.toBuilder().setPromised(ballot.toProto()).build()
                store.save(state)
                log.info("promise {} (last vote {})", ballot, if (state.hasVote) state.lastVote.ballot.toNumber() else "none")
                promiseReply(ballot, if (state.hasVote) state.lastVote else null)
            } else {
                log.info("reject prepare {} (promised {})", ballot, promised)
                PrepareReply.newBuilder().setOk(false).setPromised(promised.toProto()).build()
            }
        }
    }

    private fun promiseReply(ballot: ProposalNumber, lastVote: Certificate?): PrepareReply {
        val promise = Promise.newBuilder().setBallot(ballot.toProto())
        if (lastVote != null) promise.setHasVote(true).setLastVote(lastVote)
        val signed = signer.sign(Payload.newBuilder().setPromise(promise).build())
        return PrepareReply.newBuilder().setOk(true).setPromise(signed).build()
    }

    private fun rejectPrepare(reason: String): PrepareReply {
        log.warn("drop prepare: {}", reason)
        return PrepareReply.newBuilder().setOk(false).setPromised(promised.toProto()).build()
    }

    // ---------------------------------------------------------------- phase 2a -> 2av

    suspend fun accept(msg: SignedMessage): Ack {
        failIfSilent()
        if (fault == AcceptorFault.BYZANTINE) return byzantineAccept(msg)

        val (accept, reason) = checker.checkAccept(msg)
        if (accept == null) {
            log.warn("drop accept from {}: {}", msg.senderId, reason)
            return Ack.newBuilder().setOk(false).setReason(reason).build()
        }
        val ballot = accept.ballot.toNumber()

        val echo = mutex.withLock {
            when {
                ballot < promised -> return Ack.newBuilder().setOk(false).setReason("promised $promised")
                    .setPromised(promised.toProto()).build()
                ballot <= echoed -> return Ack.newBuilder().setOk(true).setReason("already echoed in $echoed").build()
            }
            state = state.toBuilder().setPromised(ballot.toProto()).setEchoed(ballot.toProto()).build()
            store.save(state)
            signer.sign(Payload.newBuilder().setEcho(Echo.newBuilder().setBallot(ballot.toProto()).setValue(accept.value)).build())
        }
        log.info("echo {} = {}", ballot, accept.value)
        broadcastEcho(echo)
        return Ack.newBuilder().setOk(true).build()
    }

    private suspend fun broadcastEcho(echo: SignedMessage) {
        for (peer in config.acceptors.keys) {
            if (peer == id) continue
            outbox.echoTo(peer, echo)
        }
        // our own echo counts too
        onEcho(echo)
    }

    // ---------------------------------------------------------------- 2av -> 2b

    suspend fun echo(msg: SignedMessage): Ack {
        failIfSilent()
        if (fault == AcceptorFault.BYZANTINE) return Ack.newBuilder().setOk(true).build()
        return onEcho(msg)
    }

    private suspend fun onEcho(msg: SignedMessage): Ack {
        val payload = verifier.open(msg, Role.ACCEPTOR)
        if (payload == null || payload.bodyCase != Payload.BodyCase.ECHO) {
            return Ack.newBuilder().setOk(false).setReason("bad echo").build()
        }
        val ballot = payload.echo.ballot.toNumber()
        val value = payload.echo.value

        val vote: SignedMessage? = mutex.withLock {
            val byBallot = echoes.getOrPut(ballot) { HashMap() }
            val previous = byBallot[msg.senderId]
            if (previous != null) {
                if (previous.first != value) log.warn("acceptor {} equivocated in {}: {} vs {}", msg.senderId, ballot, previous.first, value)
                return Ack.newBuilder().setOk(true).build()
            }
            byBallot[msg.senderId] = value to msg

            val matching = byBallot.values.filter { it.first == value }.map { it.second }
            if (matching.size < config.quorum || ballot in voted) return@withLock null

            val cert = Certificate.newBuilder().setBallot(ballot.toProto()).setValue(value).addAllEchoes(matching).build()
            voted += ballot
            val builder = state.toBuilder()
            if (!state.hasVote || ballot > state.lastVote.ballot.toNumber()) builder.setHasVote(true).setLastVote(cert)
            val canVote = ballot >= promised
            if (canVote) builder.setPromised(ballot.toProto())
            state = builder.build()
            store.save(state)
            if (!canVote) return@withLock null
            signer.sign(Payload.newBuilder().setAccepted(Accepted.newBuilder().setBallot(ballot.toProto()).setValue(value)).build())
        }
        if (vote != null) {
            log.info("vote (2b) {} = {}", ballot, value)
            config.learners.keys.forEach { outbox.acceptedTo(it, vote) }
        }
        return Ack.newBuilder().setOk(true).build()
    }

    // ---------------------------------------------------------------- faults

    private fun byzantineAccept(msg: SignedMessage): Ack {
        val payload = verifier.open(msg, Role.PROPOSER) ?: return Ack.newBuilder().setOk(true).build()
        if (payload.bodyCase != Payload.BodyCase.ACCEPT) return Ack.newBuilder().setOk(true).build()
        val ballot = payload.accept.ballot
        for (peer in config.acceptors.keys) if (peer != id) {
            val fake = Echo.newBuilder().setBallot(ballot).setValue(Random.nextInt()).build()
            outbox.echoTo(peer, signer.sign(Payload.newBuilder().setEcho(fake).build()))
        }
        for (learner in config.learners.keys) {
            val fake = Accepted.newBuilder().setBallot(ballot).setValue(Random.nextInt()).build()
            outbox.acceptedTo(learner, signer.sign(Payload.newBuilder().setAccepted(fake).build()))
        }
        log.info("BYZANTINE: equivocated in {}", ballot.toNumber())
        return Ack.newBuilder().setOk(true).build()
    }

    private fun failIfSilent() {
        if (fault == AcceptorFault.SILENT) throw StatusException(Status.UNAVAILABLE.withDescription("acceptor $id is down"))
    }

    /** For tests. */
    fun snapshot(): AcceptorState = state
}
