package com.roma.distr.common

import java.nio.file.Files
import java.nio.file.Path
import java.security.PublicKey
import java.util.Properties

enum class Role { ACCEPTOR, PROPOSER, LEARNER }

/**
 * Static membership of the cluster: who the nodes are, where they listen,
 * their public keys, and the fault bound f.
 *
 * Invariants checked here:
 *  - N (number of acceptors) >= 3f + 1
 *  - quorum Q = ceil((N + f + 1) / 2), so any two quorums share >= f + 1 acceptors,
 *    i.e. at least one correct one, and a quorum of correct acceptors always exists.
 */
class ClusterConfig(
    val f: Int,
    val acceptors: Map<Int, String>,
    val proposers: Map<Int, String>,
    val learners: Map<Int, String>,
    val publicKeys: Map<Int, PublicKey>,
) {
    val n: Int get() = acceptors.size
    val quorum: Int get() = (n + f + 1 + 1) / 2   // ceil((n + f + 1) / 2)

    init {
        require(f >= 0) { "f must be >= 0" }
        require(n >= 3 * f + 1) { "Byzantine Paxos needs N >= 3f+1 acceptors: N=$n, f=$f" }
        require(proposers.isNotEmpty()) { "at least one proposer is required" }
        require(learners.isNotEmpty()) { "at least one learner is required" }
        val all = acceptors.keys + proposers.keys + learners.keys
        require(all.size == acceptors.size + proposers.size + learners.size) { "node ids must be unique across roles" }
        require(all.all { it > 0 }) { "node ids must be positive" }
        val missing = all.filter { it !in publicKeys }
        require(missing.isEmpty()) { "missing public keys for nodes $missing (run KeyGen)" }
    }

    fun roleOf(id: Int): Role? = when (id) {
        in acceptors -> Role.ACCEPTOR
        in proposers -> Role.PROPOSER
        in learners -> Role.LEARNER
        else -> null
    }

    fun address(id: Int): String =
        acceptors[id] ?: proposers[id] ?: learners[id] ?: error("unknown node $id")

    companion object {
        /**
         * Reads a properties file such as:
         *   f=1
         *   keys.dir=keys            (relative to the config file)
         *   acceptor.1=localhost:7001
         *   proposer.101=localhost:7101
         *   learner.201=localhost:7201
         */
        fun load(file: Path): Pair<ClusterConfig, Path> {
            val props = Properties().apply { Files.newBufferedReader(file).use { load(it) } }
            val keysDir = (file.toAbsolutePath().parent ?: Path.of(".")).resolve(props.getProperty("keys.dir", "keys"))
            val (acc, prop, learn) = parseMembers(props)
            val ids = acc.keys + prop.keys + learn.keys
            val keys = ids.associateWith { id ->
                val f = Crypto.publicKeyFile(keysDir, id)
                require(Files.exists(f)) { "public key $f not found; run KeyGen first" }
                Crypto.decodePublic(Files.readString(f))
            }
            val f = props.getProperty("f")?.toInt() ?: error("config must set f")
            return ClusterConfig(f, acc, prop, learn, keys) to keysDir
        }

        fun parseMembers(props: Properties): Triple<Map<Int, String>, Map<Int, String>, Map<Int, String>> {
            fun section(prefix: String) = props.stringPropertyNames()
                .filter { it.startsWith("$prefix.") }
                .associate { it.removePrefix("$prefix.").toInt() to props.getProperty(it).trim() }
                .toSortedMap()
            return Triple(section("acceptor"), section("proposer"), section("learner"))
        }
    }
}
