package com.roma.distr.proposer

enum class ProposerFault {
    NONE,
    /** Byzantine leader: sends Accept with one value to half of the acceptors and another value to the rest. */
    EQUIVOCATE,
}
