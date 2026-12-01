package com.roma.distr.common

import com.roma.distr.grpc.AcceptorRpcGrpcKt
import com.roma.distr.grpc.LearnerRpcGrpcKt
import com.roma.distr.grpc.SignedMessage
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/** Fire-and-forget sends between replicas. Failures are logged and ignored; the protocol tolerates lost messages. */
class Outbox(private val config: ClusterConfig) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val log = LoggerFactory.getLogger(Outbox::class.java)

    fun echoTo(acceptorId: Int, msg: SignedMessage) = scope.launch {
        try {
            AcceptorRpcGrpcKt.AcceptorRpcCoroutineStub(Transport.channel(config.address(acceptorId)))
                .withDeadlineAfter(2, TimeUnit.SECONDS).echo(msg)
        } catch (e: Exception) {
            log.debug("echo to {} failed: {}", acceptorId, e.message)
        }
    }

    fun acceptedTo(learnerId: Int, msg: SignedMessage) = scope.launch {
        try {
            LearnerRpcGrpcKt.LearnerRpcCoroutineStub(Transport.channel(config.address(learnerId)))
                .withDeadlineAfter(2, TimeUnit.SECONDS).accepted(msg)
        } catch (e: Exception) {
            log.debug("accepted to {} failed: {}", learnerId, e.message)
        }
    }
}
