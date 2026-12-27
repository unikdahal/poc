package org.apache.spark.sql.ha

import java.io.DataInputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.security.MessageDigest
import java.util.Base64
import javax.crypto.{Cipher, Mac}
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}

import com.github.luben.zstd.Zstd
/** The serialized reference contains a path and key ID only. */
case class KeyRef(file: String, fingerprint: String) {
  @transient private lazy val material = {
    val bytes = KeyRef.load(file)
    try {
      require(KeyRef.id(bytes) == fingerprint, "Recovery key differs from the admitted version")
      new SecretKeySpec(bytes, "HmacSHA256")
    } finally java.util.Arrays.fill(bytes, 0.toByte)
  }

  // The master authority file never goes to Spark executors. Wrap just this
  // term's 32-byte SASL key with an application-specific AES key (RFC 3394).
  private def wrappingKey(app: String): SecretKeySpec = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(material)
    val derived = mac.doFinal(s"batch-ha/retained-wrap-v1/$app".getBytes(UTF_8))
    try new SecretKeySpec(derived, "AES") finally java.util.Arrays.fill(derived, 0.toByte)
  }

  private[ha] def wrap(app: String, password: String): String = {
    val cipher = Cipher.getInstance("AESWrap")
    cipher.init(Cipher.WRAP_MODE, wrappingKey(app))
    val bytes = Base64.getDecoder.decode(password)
    try {
      require(bytes.length == 32)
      Base64.getEncoder.encodeToString(cipher.wrap(new SecretKeySpec(bytes, "AES")))
    } finally java.util.Arrays.fill(bytes, 0.toByte)
  }

  private[ha] def unwrap(app: String, wrapped: String): String = {
    val cipher = Cipher.getInstance("AESWrap")
    cipher.init(Cipher.UNWRAP_MODE, wrappingKey(app))
    val bytes = cipher.unwrap(Base64.getDecoder.decode(wrapped), "AES", Cipher.SECRET_KEY).getEncoded
    try Base64.getEncoder.encodeToString(bytes) finally java.util.Arrays.fill(bytes, 0.toByte)
  }

  private[ha] def cipher(app: String, shuffle: Int): FrameCipher = {
    val mac = Mac.getInstance("HmacSHA256")
    require(app.nonEmpty && shuffle > 0, "Invalid frame key domain")
    mac.init(material)
    val derived = mac.doFinal(s"batch-ha/frame-v1/$app/$shuffle".getBytes(UTF_8))
    try new FrameCipher(new SecretKeySpec(derived, "AES"))
    finally java.util.Arrays.fill(derived, 0.toByte)
  }
}

object KeyRef {
  private def id(bytes: Array[Byte]): String =
    java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

  private def load(file: String): Array[Byte] = {
    val path = Paths.get(file)
    require(path.isAbsolute && Files.isRegularFile(path), "Use an absolute path to a 32-byte raw key")
    val input = Files.newInputStream(path)
    val bytes = try input.readNBytes(33) finally input.close()
    if (bytes.length != 32) {
      java.util.Arrays.fill(bytes, 0.toByte)
      throw new IllegalArgumentException("Expected exactly 32 raw key bytes")
    }
    bytes
  }

  def admit(file: String): KeyRef = {
    val bytes = load(file)
    try KeyRef(file, id(bytes)) finally java.util.Arrays.fill(bytes, 0.toByte)
  }
}

/** Each shuffle has a distinct subkey. Within that shuffle, the Spark task attempt ID
  * and its monotonic frame counter form a unique 96-bit nonce, including task retries.
  */
private[ha] object FrameCipher {
  val Max: Int = 64 * 1024 * 1024
  private val Header = 20
  private val Tag = 16
  val Overhead: Int = Header + Tag
}

private[ha] final class FrameCipher(key: SecretKeySpec) {
  import FrameCipher._
  private val cipher = Cipher.getInstance("AES/GCM/NoPadding")
  private val aad = ByteBuffer.allocate(4)
  private val sha = MessageDigest.getInstance("SHA-256")
  private var scratch = Array.emptyByteArray
  private val inputHeader = ByteBuffer.allocate(Header)
  private def workspace(length: Int): Array[Byte] = {
    if (length > 256 * 1024) new Array[Byte](length)
    else {
      if (scratch.length < length) scratch = new Array[Byte](math.max(length, 4096))
      scratch
    }
  }

  private def setup(mode: Int, bytes: Array[Byte], reducer: Int): Unit = {
    cipher.init(mode, key, new GCMParameterSpec(128, bytes, 8, 12))
    cipher.updateAAD(bytes, 0, Header)
    cipher.updateAAD(aad.putInt(0, reducer).array())
  }

  def encode(plain: Array[Byte], reducer: Int, attempt: Long, sequence: Int,
      encodedBlock: Boolean = false): Array[Byte] = {
    require(plain.length >= 4 && plain.length <= Max && attempt >= 0 && sequence >= 0 && reducer >= 0)
    // Native IPC is already encoded by Comet. The authenticated sign bit on the
    // plaintext size records that the outer frame has no second compression layer.
    // Reuse bounded compression workspace for ordinary row frames. A single
    // oversized row must not pin its workspace for the rest of the task.
    val compressed = if (encodedBlock) plain else {
      workspace(Math.toIntExact(Zstd.compressBound(plain.length)))
    }
    val length = if (encodedBlock) plain.length else Math.toIntExact(
      Zstd.compressByteArray(compressed, 0, compressed.length, plain, 0, plain.length, 1))
    encrypt(compressed, length, if (encodedBlock) -plain.length else plain.length, reducer, attempt, sequence)
  }

  // A page writer reuses its backing array. Only the initialized prefix is
  // encrypted, synchronously, before the next Arrow batch resets the buffer.
  def encodePage(buffer: Array[Byte], length: Int, sequence: Int): Array[Byte] = {
    require(length >= 4 && length <= Max && length <= buffer.length && sequence >= 0)
    require(ByteBuffer.wrap(buffer).getInt(0) == length)
    encrypt(buffer, length, -length, 0, 0L, sequence)
  }

  private def encrypt(compressed: Array[Byte], length: Int, raw: Int, reducer: Int,
      attempt: Long, sequence: Int): Array[Byte] = {
    val size = Overhead + length
    val bytes = ByteBuffer.allocate(size).putInt(size).putInt(raw)
      .putLong(attempt).putInt(sequence).array()
    setup(Cipher.ENCRYPT_MODE, bytes, reducer)
    require(cipher.doFinal(compressed, 0, length, bytes, Header) == size - Header)
    bytes
  }

  /** Consume a borrowed IPC block without copying plaintext into a JVM array.
    * The caller retains the resulting direct ciphertext until Celeborn releases it. */
  def encodeBlock(block: ByteBuffer, map: Int, reducer: Int, attempt: Long,
      sequence: Int, output: ByteBuffer): Proof = {
    val size = Math.addExact(block.remaining(), 52)
    require(size <= Max && attempt >= 0 && sequence >= 0 && map >= 0 && reducer >= 0)
    val header = ByteBuffer.allocate(20).putInt(size).putInt(map).putInt(sequence)
      .putInt(1).putInt(block.remaining()).array()
    sha.update(header)
    sha.update(block.duplicate())
    val digest = sha.digest()
    val packet = ByteBuffer.allocate(Header).putInt(size + Header + Tag).putInt(-size)
      .putLong(attempt).putInt(sequence).array()
    setup(Cipher.ENCRYPT_MODE, packet, reducer)
    output.put(packet)
    cipher.update(ByteBuffer.wrap(header), output)
    cipher.update(block.duplicate(), output)
    cipher.doFinal(ByteBuffer.wrap(digest), output)
    require(output.position() == size + Header + Tag)
    output.flip()
    val hash = ByteBuffer.wrap(digest)
    Proof(size, 1, hash.getLong(), hash.getLong())
  }

  def decode(in: DataInputStream, first: Int, reducer: Int): Array[Byte] =
    decodeFrame(in, first, reducer, Max, None, None)

  /** Arrow result pages share the envelope, but have no map or winner vector.
    * Shuffle readers bind the inner frame to its authenticated attempt and sequence. */
  def decodeFrame(in: DataInputStream, first: Int, reducer: Int, remaining: Long,
      native: Option[Boolean], winners: Option[Array[Int]]): Array[Byte] = {
    require(first >= 0 && first <= 255 && reducer >= 0)
    inputHeader.put(0, first.toByte)
    in.readFully(inputHeader.array(), 1, Header - 1)
    val length = checkedLength(inputHeader, remaining, native) - Header
    val bytes = workspace(length)
    in.readFully(bytes, 0, length)
    decrypt(inputHeader, bytes, 0, length, reducer, native, winners)
  }

  private def checkedLength(header: ByteBuffer, remaining: Long, native: Option[Boolean]): Int = {
    val length = header.getInt(0)
    val raw = header.getInt(4)
    val size = math.abs(raw)
    require(size >= 4 && size <= Max && size <= remaining && native.forall(_ == (raw < 0)),
      "Invalid plaintext frame length or encoding")
    require(length > Overhead && (if (raw < 0) length == size + Overhead
      else length <= Zstd.compressBound(size) + Overhead), "Invalid encrypted frame length")
    length
  }

  private def decrypt(header: ByteBuffer, bytes: Array[Byte], offset: Int, length: Int,
      reducer: Int, native: Option[Boolean], winners: Option[Array[Int]]): Array[Byte] = {
    val raw = header.getInt(4)
    val size = math.abs(raw)
    setup(Cipher.DECRYPT_MODE, header.array(), reducer)
    val compressed = cipher.doFinal(bytes, offset, length)
    val plain = if (raw < 0) compressed else Zstd.decompress(compressed, size)
    val data = ByteBuffer.wrap(plain)
    require(plain.length == size && data.getInt(0) == size)
    if (native.isDefined) {
      require(size >= 16 && header.getLong(8) >= 0 && header.getInt(16) == data.getInt(8),
        "Invalid shuffle frame sequence")
      val map = data.getInt(4)
      winners.foreach { accepted =>
        require(map >= 0 && map < accepted.length && accepted(map).toLong == header.getLong(8),
          "Frame belongs to an unaccepted map attempt")
      }
    }
    plain
  }
}
