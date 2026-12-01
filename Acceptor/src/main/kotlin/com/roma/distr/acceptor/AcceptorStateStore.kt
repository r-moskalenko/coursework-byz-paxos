package com.roma.distr.acceptor

import com.roma.distr.grpc.AcceptorState
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption

/**
 * Durable acceptor state. Paxos is only safe across restarts if promises and votes
 * survive a crash, so the state is written (tmp file + fsync + atomic rename)
 * before the acceptor answers. A null path keeps state in memory only.
 */
class AcceptorStateStore(private val file: Path?) {
    fun load(): AcceptorState =
        if (file != null && Files.exists(file)) AcceptorState.parseFrom(Files.readAllBytes(file))
        else AcceptorState.getDefaultInstance()

    fun save(state: AcceptorState) {
        file ?: return
        file.toAbsolutePath().parent?.let { Files.createDirectories(it) }
        val tmp = file.resolveSibling(file.fileName.toString() + ".tmp")
        Files.newByteChannel(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING).use {
            it.write(java.nio.ByteBuffer.wrap(state.toByteArray()))
            (it as java.nio.channels.FileChannel).force(true)
        }
        Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    }
}
