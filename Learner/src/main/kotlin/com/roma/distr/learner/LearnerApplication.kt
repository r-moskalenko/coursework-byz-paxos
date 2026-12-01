package com.roma.distr.learner

import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.Transport
import com.roma.distr.common.parseArgs
import com.roma.distr.grpc.LearnerGrpcService
import com.roma.distr.service.LearnerService
import org.slf4j.LoggerFactory
import java.nio.file.Path

/** Usage: --config cluster.properties --id 201 */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val (config, _) = ClusterConfig.load(Path.of(opts["config"] ?: "cluster.properties"))
    val id = opts["id"]?.toInt() ?: error("--id is required")
    require(id in config.learners) { "node $id is not a learner" }
    val server = Transport.server(config.address(id), LearnerGrpcService(LearnerService(id, config)))
    LoggerFactory.getLogger("Learner-$id").info("learner {} listening on {} (quorum={})", id, config.address(id), config.quorum)
    server.awaitTermination()
}
