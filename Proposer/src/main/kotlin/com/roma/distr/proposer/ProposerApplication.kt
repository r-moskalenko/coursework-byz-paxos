package com.roma.distr.proposer

import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.Crypto
import com.roma.distr.common.Signer
import com.roma.distr.common.Transport
import com.roma.distr.common.parseArgs
import com.roma.distr.grpc.ProposerGrpcService
import com.roma.distr.service.ProposerService
import org.slf4j.LoggerFactory
import java.nio.file.Path

/** Usage: --config cluster.properties --id 101 [--fault NONE|EQUIVOCATE] */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val (config, keysDir) = ClusterConfig.load(Path.of(opts["config"] ?: "cluster.properties"))
    val id = opts["id"]?.toInt() ?: error("--id is required")
    require(id in config.proposers) { "node $id is not a proposer" }
    val fault = ProposerFault.valueOf(opts["fault"] ?: "NONE")

    val service = ProposerService(id, config, Signer(id, Crypto.loadPrivate(keysDir, id)), fault)
    val server = Transport.server(config.address(id), ProposerGrpcService(service))
    LoggerFactory.getLogger("Proposer-$id").info("proposer {} listening on {} (fault={})", id, config.address(id), fault)
    server.awaitTermination()
}
