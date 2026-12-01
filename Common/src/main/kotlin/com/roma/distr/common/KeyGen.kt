package com.roma.distr.common

import java.nio.file.Files
import java.nio.file.Path
import java.util.Properties

/**
 * Generates an Ed25519 key pair for every node listed in the cluster config.
 * Usage: KeyGen <cluster.properties>
 * Writes <keys.dir>/<id>.pub and <keys.dir>/<id>.key. Existing keys are kept.
 * In a real deployment each node would keep only its own .key file.
 */
fun main(args: Array<String>) {
    val file = Path.of(args.firstOrNull() ?: "cluster.properties")
    val props = Properties().apply { Files.newBufferedReader(file).use { load(it) } }
    val dir = (file.toAbsolutePath().parent ?: Path.of(".")).resolve(props.getProperty("keys.dir", "keys"))
    Files.createDirectories(dir)
    val (a, p, l) = ClusterConfig.parseMembers(props)
    for (id in a.keys + p.keys + l.keys) {
        if (Files.exists(Crypto.privateKeyFile(dir, id))) continue
        val kp = Crypto.generateKeyPair()
        Files.writeString(Crypto.publicKeyFile(dir, id), Crypto.encodePublic(kp.public))
        Files.writeString(Crypto.privateKeyFile(dir, id), Crypto.encodePrivate(kp.private))
        println("generated keys for node $id")
    }
    println("keys are in $dir")
}
