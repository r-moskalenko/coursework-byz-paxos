package com.roma.distr.common

import com.roma.distr.grpc.Accept
import com.roma.distr.grpc.Certificate
import com.roma.distr.grpc.DecisionReply
import com.roma.distr.grpc.Payload
import com.roma.distr.grpc.Promise
import com.roma.distr.grpc.SignedMessage

/**
 * All the checks that let correct nodes ignore what Byzantine nodes claim
 * unless it is backed by enough signatures. Used by acceptors (to check an
 * Accept), by proposers (to pick a safe value), and by learners / clients
 * (to check a decision).
 */
class ProofChecker(private val config: ClusterConfig) {
    private val verifier = Verifier(config)

    /** A certificate is valid if Q distinct acceptors signed Echo(ballot, value). */
    fun isValidCertificate(cert: Certificate): Boolean {
        val signers = HashSet<Int>()
        for (m in cert.echoesList) {
            val p = verifier.open(m, Role.ACCEPTOR) ?: return false
            if (p.bodyCase != Payload.BodyCase.ECHO) return false
            if (p.echo.ballot != cert.ballot || p.echo.value != cert.value) return false
            signers += m.senderId
        }
        return signers.size >= config.quorum
    }

    fun openPromise(msg: SignedMessage, ballot: ProposalNumber): Promise? {
        val p = verifier.open(msg, Role.ACCEPTOR) ?: return null
        if (p.bodyCase != Payload.BodyCase.PROMISE) return null
        val promise = p.promise
        if (promise.ballot.toNumber() != ballot) return null
        if (promise.hasVote) {
            if (promise.lastVote.ballot.toNumber() >= ballot) return null
            if (!isValidCertificate(promise.lastVote)) return null
        }
        return promise
    }

    sealed class SafeValue {
        /** No acceptor in the quorum reported a certificate: any value is safe. */
        object Free : SafeValue()
        /** The highest reported certificate fixes the value. */
        data class Forced(val value: Int, val ballot: ProposalNumber) : SafeValue()
        data class Invalid(val reason: String) : SafeValue()
    }

    /**
     * Given signed promises for [ballot], returns which value may be proposed.
     * Needs Q valid promises from distinct acceptors. Because Q promises overlap
     * any 2b quorum in at least one correct acceptor, a chosen value always shows
     * up as the highest certificate, and Byzantine acceptors cannot forge a
     * higher one (they would need Q signatures).
     */
    fun safeValue(promises: List<SignedMessage>, ballot: ProposalNumber): SafeValue {
        val valid = HashMap<Int, Promise>()
        for (m in promises) {
            val p = openPromise(m, ballot) ?: continue
            valid.putIfAbsent(m.senderId, p)
        }
        if (valid.size < config.quorum) return SafeValue.Invalid("only ${valid.size} valid promises, need ${config.quorum}")
        val votes = valid.values.filter { it.hasVote }.map { it.lastVote }
        if (votes.isEmpty()) return SafeValue.Free
        val top = votes.maxOf { it.ballot.toNumber() }
        val values = votes.filter { it.ballot.toNumber() == top }.map { it.value }.toSet()
        // Two valid certificates for different values in one ballot would mean more than f faults.
        if (values.size != 1) return SafeValue.Invalid("conflicting certificates at ballot $top")
        return SafeValue.Forced(values.single(), top)
    }

    /** Checks that an Accept is signed by its ballot's proposer and carries a proof that its value is safe. */
    fun checkAccept(msg: SignedMessage): Pair<Accept?, String> {
        val p = verifier.open(msg, Role.PROPOSER) ?: return null to "bad signature or sender"
        if (p.bodyCase != Payload.BodyCase.ACCEPT) return null to "not an Accept"
        val accept = p.accept
        val ballot = accept.ballot.toNumber()
        if (ballot.proposerId != msg.senderId) return null to "ballot $ballot does not belong to sender ${msg.senderId}"
        return when (val safe = safeValue(accept.promisesList, ballot)) {
            is SafeValue.Invalid -> null to safe.reason
            is SafeValue.Free -> accept to "ok"
            is SafeValue.Forced ->
                if (safe.value == accept.value) accept to "ok"
                else null to "value ${accept.value} is not safe, must be ${safe.value} (certificate at ${safe.ballot})"
        }
    }

    /** A decision is proven by Q signed Accepted(ballot, value) from distinct acceptors. */
    fun isValidDecision(d: DecisionReply): Boolean {
        if (!d.decided) return false
        val signers = HashSet<Int>()
        for (m in d.proofList) {
            val p = verifier.open(m, Role.ACCEPTOR) ?: return false
            if (p.bodyCase != Payload.BodyCase.ACCEPTED) return false
            if (p.accepted.ballot != d.ballot || p.accepted.value != d.value) return false
            signers += m.senderId
        }
        return signers.size >= config.quorum
    }
}
