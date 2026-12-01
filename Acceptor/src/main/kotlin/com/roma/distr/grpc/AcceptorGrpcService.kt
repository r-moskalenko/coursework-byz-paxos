package com.roma.distr.grpc

import com.roma.distr.service.AcceptorService

/** gRPC adapter; all logic lives in AcceptorService. */
class AcceptorGrpcService(private val acceptor: AcceptorService) : AcceptorRpcGrpcKt.AcceptorRpcCoroutineImplBase() {
    override suspend fun prepare(request: SignedMessage): PrepareReply = acceptor.prepare(request)
    override suspend fun accept(request: SignedMessage): Ack = acceptor.accept(request)
    override suspend fun echo(request: SignedMessage): Ack = acceptor.echo(request)
}
