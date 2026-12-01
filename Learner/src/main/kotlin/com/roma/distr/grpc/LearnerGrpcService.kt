package com.roma.distr.grpc

import com.roma.distr.service.LearnerService

class LearnerGrpcService(private val learner: LearnerService) : LearnerRpcGrpcKt.LearnerRpcCoroutineImplBase() {
    override suspend fun accepted(request: SignedMessage): Ack = learner.accepted(request)
    override suspend fun getDecision(request: DecisionRequest): DecisionReply = learner.getDecision()
}
