package com.roma.distr.it

import com.roma.distr.acceptor.AcceptorFault
import com.roma.distr.acceptor.AcceptorStateStore
import com.roma.distr.common.ClusterConfig
import com.roma.distr.common.Crypto
import com.roma.distr.common.Signer
import com.roma.distr.common.Transport
import com.roma.distr.grpc.AcceptorGrpcService
import com.roma.distr.grpc.LearnerGrpcService
import com.roma.distr.grpc.ProposerGrpcService
import com.roma.distr.proposer.ProposerFault
import com.roma.distr.service.AcceptorService
import com.roma.distr.service.LearnerService
import com.roma.distr.service.ProposerService
import io.grpc.Server
import java.nio.file.Path
import java.security.KeyPair
import java.util.concurrent.atomic.AtomicInteger

/**
 * A whole cluster in one JVM over in-process gRPC.
 * Acceptors have ids 1..N, proposers 101.., learners 201..
 */
class Cluster(
    val f: Int = 1,
    n: Int = 3 * f + 1,
    proposerCount: Int = 2,
    learnerCount: Int = 2,
    private val acceptorFaults: Map<Int, AcceptorFault> = emptyMap(),
    private val proposerFaults: Map<Int, ProposerFault> = emptyMap(),
    private val stateDir: Path? = null,
) : AutoCloseable {
    private val name = "cluster${counter.incrementAndGet()}"
    val keys: Map<Int, KeyPair>
    val config: ClusterConfig
    val acceptors = HashMap<Int, AcceptorService>()
    val proposers = HashMap<Int, ProposerService>()
    val learners = HashMap<Int, LearnerService>()
    private val servers = HashMap<Int, Server>()

    init {
        val a = (1..n).associateWith { "inprocess:$name-$it" }
        val p = (101 until 101 + proposerCount).associateWith { "inprocess:$name-$it" }
        val l = (201 until 201 + learnerCount).associateWith { "inprocess:$name-$it" }
        keys = (a.keys + p.keys + l.keys).associateWith { Crypto.generateKeyPair() }
        config = ClusterConfig(f, a, p, l, keys.mapValues { it.value.public })

        a.keys.forEach { startAcceptor(it) }
        for (id in p.keys) {
            val s = ProposerService(id, config, signer(id), proposerFaults[id] ?: ProposerFault.NONE,
                rpcTimeoutMs = 500, decisionTimeoutMs = 800)
            proposers[id] = s
            servers[id] = Transport.server(config.address(id), ProposerGrpcService(s))
        }
        for (id in l.keys) {
            val s = LearnerService(id, config)
            learners[id] = s
            servers[id] = Transport.server(config.address(id), LearnerGrpcService(s))
        }
    }

    fun signer(id: Int) = Signer(id, keys.getValue(id).private)

    fun startAcceptor(id: Int) {
        val store = AcceptorStateStore(stateDir?.resolve("acceptor-$id.state"))
        val s = AcceptorService(id, config, signer(id), store, acceptorFaults[id] ?: AcceptorFault.NONE)
        acceptors[id] = s
        servers[id] = Transport.server(config.address(id), AcceptorGrpcService(s))
    }

    /** Simulates a crash: the server goes away and its in-memory state is lost. */
    fun crashAcceptor(id: Int) {
        servers.remove(id)?.shutdownNow()?.awaitTermination()
        acceptors.remove(id)
    }

    override fun close() {
        servers.values.forEach { it.shutdownNow() }
    }

    companion object {
        private val counter = AtomicInteger()
    }
}
