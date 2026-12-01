package com.roma.distr.grpc

import com.roma.distr.service.ProposerService

class ProposerGrpcService(private val proposer: ProposerService) : ProposerRpcGrpcKt.ProposerRpcCoroutineImplBase() {
    override suspend fun propose(request: ProposeRequest): ProposeReply = proposer.propose(request.value)
}
