package com.roma.distr.common

import com.google.protobuf.InvalidProtocolBufferException
import com.roma.distr.grpc.Payload
import com.roma.distr.grpc.SignedMessage
import java.security.PrivateKey

/** Signs outgoing messages as node [id]. */
class Signer(val id: Int, private val key: PrivateKey) {
    fun sign(payload: Payload): SignedMessage {
        val bytes = payload.toByteString()
        return SignedMessage.newBuilder()
            .setSenderId(id)
            .setPayload(bytes)
            .setSignature(com.google.protobuf.ByteString.copyFrom(Crypto.sign(key, bytes.toByteArray())))
            .build()
    }
}

/**
 * Authenticates incoming messages: the sender must be a known node with the
 * expected role, and the signature must verify against that node's public key.
 * Returns the parsed payload, or null if anything is wrong.
 */
class Verifier(private val config: ClusterConfig) {
    fun open(msg: SignedMessage, expectedRole: Role): Payload? {
        if (config.roleOf(msg.senderId) != expectedRole) return null
        val key = config.publicKeys[msg.senderId] ?: return null
        if (!Crypto.verify(key, msg.payload.toByteArray(), msg.signature.toByteArray())) return null
        return try {
            Payload.parseFrom(msg.payload)
        } catch (e: InvalidProtocolBufferException) {
            null
        }
    }
}
