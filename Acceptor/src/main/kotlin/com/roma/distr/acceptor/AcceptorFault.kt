package com.roma.distr.acceptor

/** Fault injection, so the Byzantine cases can be demonstrated and tested. */
enum class AcceptorFault {
    /** Correct acceptor. */
    NONE,
    /** Crashed: every RPC fails. */
    SILENT,
    /**
     * Malicious: promises every ballot while hiding its votes, accepts any Accept
     * without checking the proof, echoes a different random value to each acceptor,
     * and sends random votes to the learners.
     */
    BYZANTINE,
}
