package org.apache.spark.sql.ha

import java.io.{BufferedOutputStream, DataInputStream, FilterInputStream, InputStream}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.security.{DigestOutputStream, MessageDigest}
import javax.crypto.{Cipher, Mac}
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}

import com.github.luben.zstd.Zstd
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.{SparkContext, TaskContext}
import org.apache.spark.util.{SerializableConfiguration, Utils}

/** Only the key reference and its fingerprint may cross Spark's serialization boundary. */
case class KeyRef(file: String, fingerprint: String) {
  @transient private lazy val material = {
    val bytes = KeyRef.load(file)
    try {
      require(KeyRef.id(bytes) == fingerprint, "Recovery key differs from the admitted version")
      new SecretKeySpec(bytes, "HmacSHA256")
    } finally java.util.Arrays.fill(bytes, 0.toByte)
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

  // The caller owns a whole immutable receipt packet. Authenticate directly
  // from it instead of reconstructing header and ciphertext via an InputStream.
  def decodePacket(packet: Array[Byte], reducer: Int, remaining: Long,
      winners: Array[Int]): Array[Byte] = {
    require(reducer >= 0 && packet.length >= Header, "Invalid receipt packet")
    val header = ByteBuffer.wrap(packet)
    require(checkedLength(header, remaining, Some(true)) == packet.length,
      "Receipt packet does not contain exactly one frame")
    decrypt(header, packet, Header, packet.length - Header, reducer, Some(true), Some(winners))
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

case class Pack(first: Int, file: String, offsets: Array[Long], sha256: Array[String] = Array.empty) {
  def end: Int = Math.addExact(first, offsets.length - 1)

  def digest(index: Int): String = {
    require(sha256.length == offsets.length - 1 && sha256(index).matches("[0-9a-f]{64}"),
      "Invalid checkpoint range digest")
    sha256(index)
  }
}

case class Archive(app: String, packs: Array[Pack]) {
  def validate(totals: Array[Proof]): Unit = {
    require(app.nonEmpty && totals.nonEmpty && packs.map(_.file).distinct.length == packs.length,
      "Invalid checkpoint application or duplicate pack")
    var expected = 0
    packs.foreach { pack =>
      require(pack.file.nonEmpty && pack.offsets.length >= 2 && pack.first == expected &&
        pack.end > expected && pack.end <= totals.length)
      require(pack.offsets.head == 0L && pack.offsets.last >= 0)
      (pack.first until pack.end).foreach { r =>
        val i = r - pack.first
        val digest = pack.digest(i)
        val length = Math.subtractExact(pack.offsets(i + 1), pack.offsets(i))
        require(length >= 0 && (length == 0) == (totals(r).rows == 0))
        if (length == 0) require(digest == Archive.EmptyDigest, "Invalid empty checkpoint digest")
      }
      expected = pack.end
    }
    require(expected == totals.length)
  }

  def open(cursor: Storage.PackCursor, reducer: Int): InputStream = {
    val pack = packs.find(p => p.first <= reducer && reducer < p.end).get
    cursor.open(pack, reducer - pack.first)
  }

  def open(conf: Configuration, reducer: Int): InputStream = {
    val pack = packs.find(p => p.first <= reducer && reducer < p.end).get
    val i = reducer - pack.first
    Storage.openRange(conf, new Path(pack.file), pack.offsets.last,
      pack.offsets(i), pack.offsets(i + 1), pack.digest(i))
  }
}

private[ha] object Archive {
  private val EmptyDigest = Digest("")
  def grouping(totals: Array[Proof], target: Long): Vector[(Int, Int)] = {
    require(target > 0)
    val packs = Vector.newBuilder[(Int, Int)]
    var first = 0
    var size = 0L
    totals.indices.foreach { i =>
      if (size >= target || (size > 0 && totals(i).bytes > target - size) || i - first >= 128) {
        packs += first -> i
        first = i
        size = 0
      }
      size = Math.addExact(size, totals(i).bytes)
    }
    if (first < totals.length) packs += first -> totals.length
    packs.result()
  }

  // Both paths authenticate every packet against the winning attempt, verify
  // the full reducer proof and hash exactly the bytes written to storage.
  private[ha] def writePack(conf: Configuration, endpoint: Endpoint, base: String,
      seal: Seal, fields: Int, first: Int, end: Int)(sourceFor: Int => InputStream): Pack = {
    buildPack(conf, endpoint, base, seal, first, end) { (reducer, output, crypto) =>
      val source = sourceFor(reducer)
      val tee = new FilterInputStream(source) {
        override def read(): Int = {
          val b = super.read()
          if (b >= 0) output.write(b)
          b
        }
        override def read(bytes: Array[Byte], off: Int, len: Int): Int = {
          val n = super.read(bytes, off, len)
          if (n > 0) output.write(bytes, off, n)
          n
        }
      }
      new CelebornIO.Frames(tee, fields, seal.totals(reducer), Some(crypto),
        reducer, Some(seal.winners))
    }
  }

  private[ha] def writeInlinePack(conf: Configuration, endpoint: Endpoint, base: String,
      seal: Seal, capture: InlineArchive): Pack = {
    require(capture.ready)
    val end = seal.totals.length
    seal.totals.indices.foreach { r =>
      if (seal.totals(r).bytes == 0)
        require(capture.slice(r).isEmpty, "Unexpected packet for empty reducer")
    }
    buildPack(conf, endpoint, base, seal, 0, end) { (reducer, output, crypto) =>
      val packets = capture.slice(reducer).iterator.map { packet =>
        output.write(packet)
        packet
      }
      new CelebornIO.Frames(InputStream.nullInputStream(), NativeFrames.Block,
        seal.totals(reducer), Some(crypto), reducer, Some(seal.winners), Some(packets))
    }
  }

  private def buildPack(conf: Configuration, endpoint: Endpoint, base: String, seal: Seal,
      first: Int, end: Int)(reader: (Int, java.io.OutputStream, FrameCipher) => CelebornIO.Frames): Pack = {
    val path = Storage.uniquePath(new Path(base, seal.shuffle.toString), ".pack")
    val offsets = new Array[Long](end - first + 1)
    val digests = new Array[String](end - first)
    val crypto = endpoint.key.cipher(endpoint.app, seal.shuffle)
    val length = Storage.writeFile(conf, path) { raw =>
      val sha = MessageDigest.getInstance("SHA-256")
      val output = new BufferedOutputStream(new DigestOutputStream(raw, sha), 64 * 1024)
      (first until end).foreach { reducer =>
        if (seal.totals(reducer).bytes > 0) {
          val rows = reader(reducer, output, crypto)
          Utils.tryWithSafeFinally(rows.verifyRemaining())(rows.close())
          output.flush()
        }
        offsets(reducer - first + 1) = raw.getPos
        digests(reducer - first) = java.util.HexFormat.of().formatHex(sha.digest())
      }
    }
    require(length == offsets.last, "Checkpoint offset mismatch")
    Pack(first, path.toString, offsets, digests)
  }

  def persist(sc: SparkContext, endpoint: Endpoint, base: String, seal: Seal, fields: Int,
      target: Long, inline: Option[InlineArchive]): Seal = {
    val start = System.nanoTime()
    val groups = grouping(seal.totals, target)
    val packs = inline match {
      case Some(capture) =>
        require(fields == NativeFrames.Block && groups.size == 1 && capture.ready)
        Array(writeInlinePack(sc.hadoopConfiguration, endpoint, base, seal, capture))
      case None =>
        val conf = new SerializableConfiguration(sc.hadoopConfiguration)
        sc.parallelize(groups, groups.length).map { case (first, end) =>
          val ctx = TaskContext.get()
          lazy val client = endpoint.taskClient(ctx)
          writePack(conf.value, endpoint, base, seal, fields, first, end) { reducer =>
            CelebornIO.stream(client, seal, reducer, ctx, CelebornIO.noMetrics)
          }
        }.collect()
    }
    val archive = Archive(endpoint.app, packs)
    archive.validate(seal.totals)
    val elapsed = (System.nanoTime() - start) / 1000000L
    println(s"HA CHECKPOINT shuffle=${seal.shuffle} bytes=${packs.map(_.offsets.last).sum} " +
      s"files=${packs.length} ms=$elapsed inline=${inline.isDefined}")
    seal.copy(archive = Some(archive))
  }
}
