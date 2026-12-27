package org.apache.spark.sql.ha

import java.io.{ByteArrayOutputStream, DataInputStream, BufferedInputStream}
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.HexFormat

import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.SerializableConfiguration

/** In both modes delivery is provisional until stream returns successfully. */
sealed trait StreamMode
object StreamMode {
  case object Ordinary extends StreamMode
  case object ShuffleOnly extends StreamMode
}

final case class ArrowBatch(index: Int, rows: Long, ipc: Array[Byte])
final case class StreamResult(schema: String, timeZone: String, rows: Long, pages: Int, bytes: Long)

private[ha] final case class ResultLimits(rows: Long, bytes: Long, pages: Int, pageRows: Int,
    pageBytes: Int, partitions: Int, tasks: Int, streamPartitionBytes: Long) {
  def remaining(n: Long, size: Long, count: Int): ResultLimits = {
    require(n > 0 && n <= pageRows && size > 0 && size <= pageBytes, "Invalid Arrow page")
    require(n <= rows && size <= bytes && count <= pages, "SQL result limit exceeded")
    copy(rows = rows - n, bytes = bytes - size, pages = pages - count)
  }
}

private[ha] object ResultLimits {
  private val MiB = 1024 * 1024
  def apply(options: Map[String, String]): ResultLimits = {
    def limit(name: String, default: Long, max: Long, min: Long = 1L): Long = {
      val value = options.get(name).fold(default)(_.toLong)
      require(value >= min && value <= max, s"Invalid $name")
      value
    }
    ResultLimits(
      limit("maxResultRows", 10000000, 1000000000),
      limit("maxResultBytes", 1024L * MiB, 1024L * 1024 * MiB),
      limit("maxResultPages", 8192, 32768).toInt,
      limit("maxResultPageRows", 4096, 65536).toInt,
      limit("maxResultPageBytes", 8 * MiB, FrameCipher.Max - 4, 1024).toInt,
      limit("maxResultPartitions", 16384, 65536).toInt,
      limit("resultTasks", 8, 64).toInt,
      limit("streamPartitionBytes", 16 * MiB, 128 * MiB))
  }
}

// Store the object descriptor once per nonempty winning task. Lengths are ciphertext
// lengths. Each page is independently authenticated and can be read with a range GET.
private[ha] final case class ArrowSlice(rows: Long, length: Int, sha256: String)
private[ha] final case class ArrowPack(obj: CheckpointObject, slices: Vector[ArrowSlice])
private[ha] final case class PackedResult(schema: String, packs: Vector[ArrowPack], timeZone: String) {
  def index(directory: Path, limits: ResultLimits): ResultIndex = {
    val pages = Vector.newBuilder[ArrowPage]
    val ranges = Vector.newBuilder[ArrowRange]
    var remaining = limits
    require(packs.length <= limits.partitions, "Too many Arrow result files")
    packs.foreach { pack =>
      val file = new Path(pack.obj.file)
      require(file.getParent == directory && file.getName.matches("[0-9a-f-]{36}\\.arrow") &&
        pack.obj.sha256.matches("[0-9a-f]{64}") && pack.slices.nonEmpty, "Invalid Arrow pack")
      var start = 0L
      pack.slices.foreach { slice =>
        require(slice.length > ArrowResults.Overhead && slice.sha256.matches("[0-9a-f]{64}"))
        remaining = remaining.remaining(slice.rows, slice.length - ArrowResults.Overhead, 1)
        pages += ArrowPage(pack.obj, slice.rows)
        ranges += ArrowRange(start, slice)
        start = Math.addExact(start, slice.length.toLong)
      }
      require(start == pack.obj.length, "Invalid Arrow pack length")
    }
    ResultIndex(ArrowResult(schema, pages.result(), timeZone), ranges.result())
  }
}

private[ha] final case class ArrowRange(start: Long, slice: ArrowSlice)
/** The internal length word is part of the authenticated plaintext. Flight
  * can consume the IPC range without copying a second page on the heap. */
private[ha] final class VerifiedPage(private val frame: Array[Byte]) {
  def length: Int = frame.length - 4
  def stream: java.io.ByteArrayInputStream = new java.io.ByteArrayInputStream(frame, 4, length)
  def copyIpc(): Array[Byte] = java.util.Arrays.copyOfRange(frame, 4, frame.length)
}

private[ha] final case class ResultIndex(result: ArrowResult, ranges: Vector[ArrowRange]) {
  def fetch(cursor: Storage.ResultCursor, key: KeyRef, index: Int): VerifiedPage = {
    val obj = result.pages(index).obj
    val range = ranges(index)
    val end = range.start + range.slice.length
    val source = cursor.open(obj, range.start, end, range.slice.sha256)
    RunStore.use(new DataInputStream(new BufferedInputStream(source, 4))) { in =>
      // A corrupted frame header must not cause a larger allocation than the admitted page.
      in.mark(4)
      require(in.readInt() == range.slice.length, "Invalid Arrow frame length")
      in.reset()
      val size = range.slice.length - FrameCipher.Overhead
      val bytes = key.cipher("arrow/" + obj.file, 1)
        .decodeFrame(in, in.readUnsignedByte(), 0, size, None, None)
      require(in.read() == -1 && bytes.length == size)
      new VerifiedPage(bytes)
    }
  }
}

private[ha] object ArrowResults {
  val Overhead = 4 + 20 + 16 // plaintext size, authenticated frame header and GCM tag
  private val Prefix = "arrow-packs-v1:"
  private val MaxSchema = 1024 * 1024
  private val MaxManifest = 16 * 1024 * 1024

  def encode(manifest: PackedResult): String = {
    val value = Prefix + Codec.encode(manifest)
    require(value.length <= MaxManifest, "Arrow manifest exceeds 16 MiB")
    value
  }

  def decode(value: String): PackedResult = {
    require(value.length <= MaxManifest, "Arrow manifest exceeds 16 MiB")
    if (value.startsWith(Prefix)) Codec.decode(value.substring(Prefix.length), classOf[PackedResult])
    else {
      // The original format contained one complete frame per file.
      val old = Codec.decode(value, classOf[ArrowResult])
      PackedResult(old.schema, old.pages.map { page =>
        ArrowPack(page.obj, Vector(ArrowSlice(page.rows, Math.toIntExact(page.obj.length),
          page.obj.sha256)))
      }, old.timeZone)
    }
  }

  private final case class Format(schema: StructType, zone: String) {
    def json: String = {
      val value = schema.json
      require(value.length <= MaxSchema, "Arrow result schema too large")
      value
    }
  }

  // Spark's toBatchWithSchemaIterator uses an estimate and an unlimited child allocator.
  // Enforce both the native allocation limit and the actual serialized IPC page size.
  private final class PageBuffer(limit: Int, framed: Boolean)
      extends ByteArrayOutputStream(math.min(8192, limit)) {
    private val prefix = if (framed) 4 else 0
    override def write(b: Int): Unit = {
      require(count < limit + prefix, "Arrow page exceeds maxResultPageBytes")
      super.write(b)
    }
    override def write(bytes: Array[Byte], offset: Int, n: Int): Unit = {
      require(n <= limit + prefix - count, "Arrow page exceeds maxResultPageBytes")
      super.write(bytes, offset, n)
    }
    def begin(): Unit = { count = prefix }
    def encrypted(cipher: FrameCipher, sequence: Int): Array[Byte] = {
      require(framed)
      ByteBuffer.wrap(buf).putInt(count)
      cipher.encodePage(buf, count, sequence)
    }
  }

  private def encodePages(rows: Iterator[InternalRow], format: Format, limits: ResultLimits,
      framed: Boolean)(consume: (Long, PageBuffer) => Unit): Unit = {
    val schema = ArrowUtils.toArrowSchema(format.schema, format.zone, false, false)
    val nativeLimit = math.max(1024L * 1024, 4L * limits.pageBytes)
    val target = math.min(4L * 1024 * 1024, limits.pageBytes / 2L)
    var remaining = limits
    RunStore.use(ArrowUtils.rootAllocator.newChildAllocator("ha-result", 0L, nativeLimit)) {
      allocator => RunStore.use(VectorSchemaRoot.create(schema, allocator)) { root =>
        val writer = ArrowWriter.create(root)
        val buffer = new PageBuffer(limits.pageBytes, framed)
        while (rows.hasNext) {
          var n = 0
          var estimate = 0L
          while (n < limits.pageRows && estimate < target && rows.hasNext) {
            require(remaining.pages > 0 && remaining.rows > n && remaining.bytes > 0,
              "SQL result limit exceeded")
            val row = rows.next()
            estimate += (row match {
              case unsafe: UnsafeRow => unsafe.getSizeInBytes.toLong
              case other => 16L * other.numFields
            })
            writer.write(row)
            n += 1
          }
          writer.finish()
          buffer.begin()
          RunStore.use(new ArrowStreamWriter(root, null, buffer)) { stream =>
            stream.start()
            stream.writeBatch()
            stream.end()
          }
          remaining = remaining.remaining(n, buffer.size() - (if (framed) 4 else 0), 1)
          consume(n, buffer)
          writer.reset()
        }
      }
    }
  }

  private def write(rows: Iterator[InternalRow], format: Format, limits: ResultLimits,
      conf: Configuration, directory: String, key: KeyRef): Option[ArrowPack] = {
    if (!rows.hasNext) return None
    val path = Storage.uniquePath(new Path(directory), ".arrow")
    val cipher = key.cipher("arrow/" + path.toString, 1)
    val sha = MessageDigest.getInstance("SHA-256")
    val slices = Vector.newBuilder[ArrowSlice]
    var sequence = 0
    val obj = Storage.writeObject(conf, path) { out =>
      encodePages(rows, format, limits, framed = true) { (n, buffer) =>
        // A fresh UUID file derives a distinct key even for speculative task attempts.
        val packet = buffer.encrypted(cipher, sequence)
        out.write(packet)
        slices += ArrowSlice(n, packet.length, HexFormat.of().formatHex(sha.digest(packet)))
        sequence += 1
      }
    }
    Some(ArrowPack(obj, slices.result()))
  }

  def spool(data: DataFrame, directory: String, key: KeyRef, limits: ResultLimits,
      check: () => Unit): PackedResult = {
    val spark = data.sparkSession
    val format = Format(data.schema, spark.sessionState.conf.sessionLocalTimeZone)
    val schema = format.json
    val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
    val input = data.queryExecution.toRdd
    require(input.getNumPartitions <= limits.partitions, "Too many result partitions")
    val packs = Vector.newBuilder[ArrowPack]
    var remaining = limits
    // Process bounded groups of tasks, retaining only admitted descriptors in partition order.
    (0 until input.getNumPartitions).grouped(limits.tasks).foreach { group =>
      check()
      val budget = remaining
      val files = input.context.runJob(input, (rows: Iterator[InternalRow]) =>
        write(rows, format, budget, conf.value, directory, key), group)
      files.foreach(_.foreach { pack =>
        pack.slices.foreach { slice =>
          remaining = remaining.remaining(slice.rows, slice.length - Overhead, 1)
        }
        packs += pack
      })
    }
    PackedResult(schema, packs.result(), format.zone)
  }

  def stream(data: DataFrame, limits: ResultLimits, check: () => Unit,
      consume: ArrowBatch => Unit): StreamResult = {
    val spark = data.sparkSession
    val format = Format(data.schema, spark.sessionState.conf.sessionLocalTimeZone)
    val schema = format.json
    val input = data.queryExecution.toRdd
    require(input.getNumPartitions <= limits.partitions, "Too many result partitions")
    var remaining = limits
    (0 until input.getNumPartitions).foreach { partition =>
      check()
      val budget = remaining.copy(bytes = math.min(remaining.bytes, limits.streamPartitionBytes))
      // Consume only Spark's winning task output. Never invoke the client from a speculative
      // or failed attempt, and never prefetch while the synchronous callback is blocked.
      val batches = input.context.runJob(input, (rows: Iterator[InternalRow]) => {
        val pages = Vector.newBuilder[(Long, Array[Byte])]
        if (rows.hasNext) encodePages(rows, format, budget, framed = false) { (n, buffer) =>
          pages += ((n, buffer.toByteArray))
        }
        pages.result()
      }, Seq(partition)).head
      batches.foreach { case (n, bytes) =>
        check()
        val index = limits.pages - remaining.pages
        remaining = remaining.remaining(n, bytes.length, 1)
        consume(ArrowBatch(index, n, bytes))
      }
    }
    check()
    StreamResult(schema, format.zone, limits.rows - remaining.rows, limits.pages - remaining.pages,
      limits.bytes - remaining.bytes)
  }
}
