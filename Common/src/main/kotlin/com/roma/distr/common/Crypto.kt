package com.roma.distr.common

import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyFactory
import java.security.KeyPair
import java.security.KeyPairGenerator
import java.security.PrivateKey
import java.security.PublicKey
import java.security.Signature
import java.security.spec.PKCS8EncodedKeySpec
import java.security.spec.X509EncodedKeySpec
import java.util.Base64

object Crypto {
    private const val ALG = "Ed25519"

    fun generateKeyPair(): KeyPair = KeyPairGenerator.getInstance(ALG).generateKeyPair()

    fun sign(key: PrivateKey, data: ByteArray): ByteArray =
        Signature.getInstance(ALG).run {
            initSign(key)
            update(data)
            sign()
        }

    fun verify(key: PublicKey, data: ByteArray, signature: ByteArray): Boolean =
        try {
            Signature.getInstance(ALG).run {
                initVerify(key)
                update(data)
                verify(signature)
            }
        } catch (e: Exception) {
            false
        }

    fun encodePublic(key: PublicKey): String = Base64.getEncoder().encodeToString(key.encoded)
    fun encodePrivate(key: PrivateKey): String = Base64.getEncoder().encodeToString(key.encoded)

    fun decodePublic(s: String): PublicKey =
        KeyFactory.getInstance(ALG).generatePublic(X509EncodedKeySpec(Base64.getDecoder().decode(s.trim())))

    fun decodePrivate(s: String): PrivateKey =
        KeyFactory.getInstance(ALG).generatePrivate(PKCS8EncodedKeySpec(Base64.getDecoder().decode(s.trim())))

    fun publicKeyFile(dir: Path, id: Int): Path = dir.resolve("$id.pub")
    fun privateKeyFile(dir: Path, id: Int): Path = dir.resolve("$id.key")

    fun loadPrivate(dir: Path, id: Int): PrivateKey = decodePrivate(Files.readString(privateKeyFile(dir, id)))
}
