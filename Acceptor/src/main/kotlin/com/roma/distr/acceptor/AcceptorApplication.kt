package com.roma.distr.acceptor

import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.Crypto
import com.roma.distr.common.Signer
import com.roma.distr.common.Transport
import com.roma.distr.common.parseArgs
import com.roma.distr.grpc.AcceptorGrpcService
import com.roma.distr.service.AcceptorService
import org.slf4j.LoggerFactory
import java.nio.file.Path

/**
 * Usage: --config cluster.properties --id 1 [--fault NONE|SILENT|BYZANTINE] [--state data/acceptor-1.state]
 */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val (config, keysDir) = ClusterConfig.load(Path.of(opts["config"] ?: "cluster.properties"))
    val id = opts["id"]?.toInt() ?: error("--id is required")
    val fault = AcceptorFault.valueOf(opts["fault"] ?: "NONE")
    val stateFile = Path.of(opts["state"] ?: "data/acceptor-$id.state")

    val service = AcceptorService(id, config, Signer(id, Crypto.loadPrivate(keysDir, id)), AcceptorStateStore(stateFile), fault)
    val server = Transport.server(config.address(id), AcceptorGrpcService(service))
    LoggerFactory.getLogger("Acceptor-$id").info(
        "acceptor {} listening on {} (N={}, f={}, quorum={}, fault={})",
        id, config.address(id), config.n, config.f, config.quorum, fault,
    )
    server.awaitTermination()
}
