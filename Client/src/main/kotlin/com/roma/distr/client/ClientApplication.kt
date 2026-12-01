package com.roma.distr.client

import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.ProofChecker
import com.roma.distr.common.Transport
import com.roma.distr.common.parseArgs
import com.roma.distr.common.toNumber
import com.roma.distr.grpc.ProposeRequest
import com.roma.distr.grpc.ProposerRpcGrpc
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.random.Random
import kotlin.system.exitProcess

/**
 * Usage: --config cluster.properties [--value 42]
 * Sends the value to each proposer in turn until one returns a decision. A proposer
 * that is down or misbehaving just times out and the client moves on (leader change).
 * The decision is accepted only if it carries Q valid signed votes from acceptors.
 */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val (config, _) = ClusterConfig.load(Path.of(opts["config"] ?: "cluster.properties"))
    val value = opts["value"]?.toInt() ?: Random.nextInt(1000)
    val checker = ProofChecker(config)

    for ((proposerId, address) in config.proposers) {
        try {
            val reply = ProposerRpcGrpc.newBlockingStub(Transport.channel(address))
                .withDeadlineAfter(30, TimeUnit.SECONDS)
                .propose(ProposeRequest.newBuilder().setValue(value).build())
            if (reply.decided && checker.isValidDecision(reply.decision)) {
                val d = reply.decision
                println("proposed $value via proposer $proposerId -> decided ${d.value} in ballot ${d.ballot.toNumber()} " +
                        "(proof: ${d.proofCount} signed votes, quorum ${config.quorum})")
                Transport.shutdownAll()
                exitProcess(0)
            }
            println("proposer $proposerId gave no valid decision (${reply.reason}); trying the next one")
        } catch (e: Exception) {
            println("proposer $proposerId failed: ${e.message}; trying the next one")
        }
    }
    Transport.shutdownAll()
    println("no decision")
    exitProcess(1)
}
