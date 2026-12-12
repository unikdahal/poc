package org.apache.spark.sql.ha

import java.io.{DataInputStream, EOFException, FilterInputStream, InputStream}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.security.MessageDigest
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
private[ha] final class FrameCipher(key: SecretKeySpec) {
  private val cipher = Cipher.getInstance("AES/GCM/NoPadding")
  private val Header = 20
  private val Tag = 16
  private val Max = 16 * 1024 * 1024

  private def setup(mode: Int, bytes: Array[Byte], reducer: Int): Unit = {
    cipher.init(mode, key, new GCMParameterSpec(128, bytes, 8, 12))
    cipher.updateAAD(bytes, 0, Header)
    cipher.updateAAD(ByteBuffer.allocate(4).putInt(reducer).array())
  }

  def encode(plain: Array[Byte], reducer: Int, attempt: Long, sequence: Int): Array[Byte] = {
    require(plain.length <= Max && attempt >= 0 && sequence >= 0)
    val compressed = Zstd.compress(plain, 1)
    val size = Header + compressed.length + Tag
    val bytes = ByteBuffer.allocate(size).putInt(size).putInt(plain.length)
      .putLong(attempt).putInt(sequence).array()
    setup(Cipher.ENCRYPT_MODE, bytes, reducer)
    require(cipher.doFinal(compressed, 0, compressed.length, bytes, Header) == size - Header)
    bytes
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
    val size = ByteBuffer.wrap(bytes).getInt(4)
    require(size > 0 && size <= Max)
    val plain = Zstd.decompress(compressed, size)
    require(plain.length == size && ByteBuffer.wrap(plain).getInt == size)
    plain
  }
}

case class Pack(first: Int, file: String, offsets: Array[Long]) {
  def end: Int = first + offsets.length - 1
}

case class Archive(app: String, packs: Array[Pack]) {
  def validate(totals: Array[Proof]): Unit = {
    var expected = 0
    packs.foreach { pack =>
      require(pack.first == expected && pack.end > expected && pack.end <= totals.length)
      require(pack.offsets.head == 0L && pack.offsets.last >= 0)
      (pack.first until pack.end).foreach { r =>
        val i = r - pack.first
        val length = Math.subtractExact(pack.offsets(i + 1), pack.offsets(i))
        require(length >= 0 && (length == 0) == (totals(r).rows == 0))
      }
      expected = pack.end
    }
    require(expected == totals.length)
  }

  def open(conf: Configuration, reducer: Int): InputStream = {
    val pack = packs.find(p => p.first <= reducer && reducer < p.end).get
    val i = reducer - pack.first
    val path = new Path(pack.file)
    val input = path.getFileSystem(conf).open(path)
    try {
      input.seek(pack.offsets(i))
      new Archive.Slice(input, pack.offsets(i + 1) - pack.offsets(i))
    } catch {
      case t: Throwable => input.close(); throw t
    }
  }
}

private[ha] object Archive {
  // A reducer must never read its neighbor, even if the underlying stream is truncated.
  final class Slice(input: InputStream, private var left: Long) extends InputStream {
    require(left >= 0)
    override def read(): Int = {
      if (left == 0) return -1
      val b = input.read()
      if (b == -1) throw new EOFException("Truncated checkpoint")
      left -= 1
      b
    }
    override def read(bytes: Array[Byte], offset: Int, size: Int): Int = {
      if (size == 0) return 0
      if (left == 0) return -1
      val n = input.read(bytes, offset, math.min(left, size.toLong).toInt)
      if (n == -1) throw new EOFException("Truncated checkpoint")
      left -= n
      n
    }
    override def close(): Unit = input.close()
  }

  def grouping(totals: Array[Proof], target: Long): Vector[(Int, Int)] = {
    require(target > 0)
    val packs = Vector.newBuilder[(Int, Int)]
    var first = 0
    var size = 0L
    totals.indices.foreach { i =>
      if (size >= target || i - first >= 128) {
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
      val path = new Path(s"$base/${seal.shuffle}/$first-${ctx.taskAttemptId()}.pack")
      val fs = path.getFileSystem(conf.value)
      val output = fs.create(path, false)
      val offsets = new Array[Long](end - first + 1)
      val client = endpoint.client
      val crypto = endpoint.key.cipher(endpoint.app, seal.shuffle)
      try {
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
          offsets(reducer - first + 1) = output.getPos
        }
      } finally output.close()
      require(fs.getFileStatus(path).getLen == offsets.last, "Checkpoint size mismatch")
      Pack(first, path.toString, offsets)
    }.collect()
    val archive = Archive(endpoint.app, packs)
    archive.validate(seal.totals)
    val elapsed = (System.nanoTime() - start) / 1000000L
    println(s"HA CHECKPOINT shuffle=${seal.shuffle} bytes=${packs.map(_.offsets.last).sum} " +
      s"files=${packs.length} ms=$elapsed")
    seal.copy(archive = Some(archive))
  }
}
