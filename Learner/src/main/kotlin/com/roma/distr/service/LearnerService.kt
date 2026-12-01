package com.roma.distr.service

import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.ProposalNumber
import com.roma.distr.common.Role
import com.roma.distr.common.Verifier
import com.roma.distr.common.toNumber
import com.roma.distr.grpc.Ack
import com.roma.distr.grpc.DecisionReply
import com.roma.distr.grpc.Payload
import com.roma.distr.grpc.SignedMessage
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory

/**
 * Learns the decided value: a value is chosen once Q distinct acceptors sent a
 * signed Accepted (2b) for the same ballot and value. At most f of them are
 * faulty, so at least f + 1 correct acceptors really voted for it.
 * The decision is served together with those Q signed votes, so whoever asks
 * can check it and does not have to trust the learner.
 */
class LearnerService(val id: Int, private val config: ClusterConfig) {
    private val log = LoggerFactory.getLogger("Learner-$id")
    private val verifier = Verifier(config)
    private val mutex = Mutex()

    /** ballot -> acceptor -> (value, signed vote); the first vote of an acceptor in a ballot counts. */
    private val votes = HashMap<ProposalNumber, HashMap<Int, Pair<Int, SignedMessage>>>()
    @Volatile private var decision: DecisionReply? = null
    @Volatile var safetyViolation: String? = null
        private set

    suspend fun accepted(msg: SignedMessage): Ack {
        val payload = verifier.open(msg, Role.ACCEPTOR)
        if (payload == null || payload.bodyCase != Payload.BodyCase.ACCEPTED) {
            log.warn("dropping unauthenticated vote claiming to be from {}", msg.senderId)
            return Ack.newBuilder().setOk(false).setReason("bad vote").build()
        }
        val ballot = payload.accepted.ballot.toNumber()
        val value = payload.accepted.value
        mutex.withLock {
            val byBallot = votes.getOrPut(ballot) { HashMap() }
            val prev = byBallot[msg.senderId]
            if (prev != null) {
                if (prev.first != value) log.warn("acceptor {} sent conflicting votes in {}", msg.senderId, ballot)
                return Ack.newBuilder().setOk(true).build()
            }
            byBallot[msg.senderId] = value to msg
            val matching = byBallot.values.filter { it.first == value }.map { it.second }
            if (matching.size < config.quorum) return@withLock

            val current = decision
            if (current == null) {
                decision = DecisionReply.newBuilder().setDecided(true).setValue(value)
                    .setBallot(ballot.toProto()).addAllProof(matching).build()
                log.info("DECIDED {} in ballot {} ({} votes)", value, ballot, matching.size)
            } else if (current.value != value) {
                safetyViolation = "decided ${current.value} but ballot $ballot has a quorum for $value"
                log.error("SAFETY VIOLATION: {}", safetyViolation)
            }
        }
        return Ack.newBuilder().setOk(true).build()
    }

    fun getDecision(): DecisionReply = decision ?: DecisionReply.newBuilder().setDecided(false).build()
}
