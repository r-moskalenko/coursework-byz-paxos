package com.roma.distr.common

import io.grpc.BindableService
import io.grpc.ManagedChannel
import io.grpc.Server
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

/**
 * Creates gRPC servers and (cached) channels from an address string.
 * "host:port" uses TCP; "inprocess:name" stays inside the JVM (used by the tests).
 *
 * Authentication is done by signing every protocol message (see Signer / Verifier),
 * which is what Byzantine Paxos needs, because signed messages can be forwarded
 * as proof. TLS could be added here for confidentiality, but it is not needed for safety.
 */
object Transport {
    private val channels = ConcurrentHashMap<String, ManagedChannel>()

    fun channel(address: String): ManagedChannel = channels.computeIfAbsent(address) {
        if (address.startsWith("inprocess:")) {
            InProcessChannelBuilder.forName(address.removePrefix("inprocess:")).directExecutor().build()
        } else {
            val (host, port) = splitHostPort(address)
            NettyChannelBuilder.forAddress(host, port).usePlaintext().build()
        }
    }

    fun server(address: String, vararg services: BindableService): Server {
        val builder = if (address.startsWith("inprocess:")) {
            InProcessServerBuilder.forName(address.removePrefix("inprocess:"))
        } else {
            val (host, port) = splitHostPort(address)
            NettyServerBuilder.forAddress(InetSocketAddress(host, port))
        }
        services.forEach { builder.addService(it) }
        return builder.build().start()
    }

    fun shutdownAll() {
        channels.values.forEach { it.shutdownNow().awaitTermination(1, TimeUnit.SECONDS) }
        channels.clear()
    }

    private fun splitHostPort(address: String): Pair<String, Int> {
        val i = address.lastIndexOf(':')
        require(i > 0) { "address must be host:port, got $address" }
        return address.substring(0, i) to address.substring(i + 1).toInt()
    }
}

/** Minimal "--key value" argument parsing shared by the mains. */
fun parseArgs(args: Array<String>): Map<String, String> {
    val out = HashMap<String, String>()
    var i = 0
    while (i < args.size) {
        val k = args[i]
        require(k.startsWith("--")) { "unexpected argument $k" }
        out[k.removePrefix("--")] = args.getOrNull(i + 1) ?: error("missing value for $k")
        i += 2
    }
    return out
}
