package org.apache.spark.sql.ha

import java.io.{DataInputStream, FilterInputStream, InputStream}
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
import org.apache.spark.util.SerializableConfiguration

/** Only the key reference and its fingerprint may cross Spark's serialization boundary. */
case class KeyRef(file: String, fingerprint: String) {
  @transient private lazy val material = {
    val bytes = KeyRef.load(file)
    require(KeyRef.id(bytes) == fingerprint, "Recovery key differs from the admitted version")
    bytes
  }

  private[ha] def cipher(app: String, shuffle: Int): FrameCipher = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(material, "HmacSHA256"))
    val derived = mac.doFinal(s"batch-ha/frame-v1/$app/$shuffle".getBytes(UTF_8))
    new FrameCipher(new SecretKeySpec(derived, "AES"))
  }
}

object KeyRef {
  private def id(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map("%02x".format(_)).mkString

  private def load(file: String): Array[Byte] = {
    val path = Paths.get(file)
    require(path.isAbsolute && Files.size(path) == 32, "Use an absolute path to a 32-byte raw key")
    val key = Files.readAllBytes(path)
    require(key.length == 32)
    key
  }

  def admit(file: String): KeyRef = KeyRef(file, id(load(file)))
}

/** Each shuffle has a distinct subkey. Within that shuffle, the Spark task attempt ID
  * and its monotonic frame counter form a unique 96-bit nonce, including task retries.
  */
private[ha] object FrameCipher { val Max: Int = 64 * 1024 * 1024 }

private[ha] final class FrameCipher(key: SecretKeySpec) {
  private val cipher = Cipher.getInstance("AES/GCM/NoPadding")
  private val Header = 20
  private val Tag = 16
  private val Max = FrameCipher.Max

  private def setup(mode: Int, bytes: Array[Byte], reducer: Int): Unit = {
    cipher.init(mode, key, new GCMParameterSpec(128, bytes, 8, 12))
    cipher.updateAAD(bytes, 0, Header)
    cipher.updateAAD(ByteBuffer.allocate(4).putInt(reducer).array())
  }

  def encode(plain: Array[Byte], reducer: Int, attempt: Long, sequence: Int,
      encodedBlock: Boolean = false): Array[Byte] = {
    require(plain.length <= Max && attempt >= 0 && sequence >= 0)
    // Native IPC is already encoded by Comet. The authenticated sign bit on the
    // plaintext size records that the outer frame has no second compression layer.
    val compressed = if (encodedBlock) plain else Zstd.compress(plain, 1)
    val size = Header + compressed.length + Tag
    val bytes = ByteBuffer.allocate(size).putInt(size).putInt(if (encodedBlock) -plain.length else plain.length)
      .putLong(attempt).putInt(sequence).array()
    setup(Cipher.ENCRYPT_MODE, bytes, reducer)
    require(cipher.doFinal(compressed, 0, compressed.length, bytes, Header) == size - Header)
    bytes
  }

  /** Consume a borrowed IPC block without copying plaintext into a JVM array.
    * The caller retains the resulting direct ciphertext until Celeborn releases it. */
  def encodeBlock(block: ByteBuffer, map: Int, reducer: Int, attempt: Long,
      sequence: Int, output: ByteBuffer): Proof = {
    val size = Math.addExact(block.remaining(), 52)
    require(size <= Max && attempt >= 0 && sequence >= 0)
    val header = ByteBuffer.allocate(20).putInt(size).putInt(map).putInt(sequence)
      .putInt(1).putInt(block.remaining()).array()
    val sha = MessageDigest.getInstance("SHA-256")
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

  def decode(in: DataInputStream, first: Int, reducer: Int): Array[Byte] = {
    val length = (first << 24) | (in.readUnsignedByte() << 16) |
      (in.readUnsignedByte() << 8) | in.readUnsignedByte()
    require(length > Header + Tag && length <= Zstd.compressBound(Max) + Header + Tag,
      "Invalid encrypted frame length")
    val bytes = ByteBuffer.allocate(length).putInt(length).array()
    in.readFully(bytes, 4, length - 4)
    setup(Cipher.DECRYPT_MODE, bytes, reducer)
    val compressed = cipher.doFinal(bytes, Header, length - Header)
    val raw = ByteBuffer.wrap(bytes).getInt(4)
    val size = math.abs(raw)
    require(size > 0 && size <= Max)
    val plain = if (raw < 0) compressed else Zstd.decompress(compressed, size)
    require(plain.length == size && ByteBuffer.wrap(plain).getInt == size)
    plain
  }
}

case class Pack(first: Int, file: String, offsets: Array[Long], sha256: Array[String] = Array.empty) {
  def end: Int = first + offsets.length - 1

  def digest(index: Int): String = {
    require(sha256.length == offsets.length - 1 && sha256(index).matches("[0-9a-f]{64}"),
      "Invalid checkpoint range digest")
    sha256(index)
  }
}

case class Archive(app: String, packs: Array[Pack]) {
  def validate(totals: Array[Proof]): Unit = {
    var expected = 0
    packs.foreach { pack =>
      require(pack.first == expected && pack.end > expected && pack.end <= totals.length)
      require(pack.offsets.head == 0L && pack.offsets.last >= 0)
      (pack.first until pack.end).foreach { r =>
        val i = r - pack.first
        pack.digest(i)
        val length = Math.subtractExact(pack.offsets(i + 1), pack.offsets(i))
        require(length >= 0 && (length == 0) == (totals(r).rows == 0))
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

  /** An independent Spark job streams the committed Celeborn data directly into immutable
    * shared files. A failed task leaves an unreferenced file. Only successful attempts'
    * paths are eligible for the fenced seal transaction. No shuffle rows reach the driver.
    */
  def persist(sc: SparkContext, endpoint: Endpoint, base: String, seal: Seal, fields: Int,
      target: Long): Seal = {
    val start = System.nanoTime()
    val groups = grouping(seal.totals, target)
    val conf = new SerializableConfiguration(sc.hadoopConfiguration)
    val packs = sc.parallelize(groups, groups.length).map { case (first, end) =>
      val ctx = TaskContext.get()
      val path = Storage.uniquePath(new Path(base, seal.shuffle.toString), ".pack")
      val offsets = new Array[Long](end - first + 1)
      val digests = new Array[String](end - first)
      val client = endpoint.client
      val crypto = endpoint.key.cipher(endpoint.app, seal.shuffle)
      val length = Storage.writeFile(conf.value, path) { raw =>
        val sha = MessageDigest.getInstance("SHA-256")
        val output = new DigestOutputStream(raw, sha)
        (first until end).foreach { reducer =>
          if (seal.totals(reducer).bytes > 0) {
            val source = CelebornIO.stream(client, seal, reducer, ctx, CelebornIO.noMetrics)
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
            val rows = new CelebornIO.Frames(tee, fields, seal.totals(reducer), Some(crypto), reducer)
            try rows.verifyRemaining() finally rows.close()
          }
          offsets(reducer - first + 1) = raw.getPos
          digests(reducer - first) = java.util.HexFormat.of().formatHex(sha.digest())
        }
      }
      require(length == offsets.last, "Checkpoint offset mismatch")
      Pack(first, path.toString, offsets, digests)
    }.collect()
    val archive = Archive(endpoint.app, packs)
    archive.validate(seal.totals)
    val elapsed = (System.nanoTime() - start) / 1000000L
    println(s"HA CHECKPOINT shuffle=${seal.shuffle} bytes=${packs.map(_.offsets.last).sum} " +
      s"files=${packs.length} ms=$elapsed")
    seal.copy(archive = Some(archive))
  }
}
