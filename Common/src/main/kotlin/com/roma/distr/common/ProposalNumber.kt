package com.roma.distr.common

import com.roma.distr.grpc.Ballot

/**
 * Ballot number: ordered by round, ties broken by proposer id, so two proposers
 * never use the same ballot. ZERO is lower than every real ballot (round >= 1),
 * which removes the nullable comparisons of the old version.
 */
data class ProposalNumber(val round: Int, val proposerId: Int) : Comparable<ProposalNumber> {
    override fun compareTo(other: ProposalNumber): Int =
        compareValuesBy(this, other, ProposalNumber::round, ProposalNumber::proposerId)

    fun toProto(): Ballot = Ballot.newBuilder().setRound(round).setProposerId(proposerId).build()

    override fun toString() = "$round.$proposerId"

    companion object {
        val ZERO = ProposalNumber(0, 0)
        fun of(b: Ballot) = ProposalNumber(b.round, b.proposerId)
    }
}

fun Ballot.toNumber() = ProposalNumber.of(this)
