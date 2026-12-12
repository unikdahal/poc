package org.apache.spark.sql.ha

import java.io.{ByteArrayOutputStream, DataInputStream, DataOutputStream, InputStream}
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.{ArrayList, Base64}
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.celeborn.client.ShuffleClient
import org.apache.celeborn.client.read.MetricsCallback
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.protocol.PbPartitionLocation
import org.apache.celeborn.common.util.PbSerDeUtils
import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.shuffle.celeborn.SparkUtils
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition}

case class Endpoint(app: String, host: String, port: Int, tenant: String, user: String) {
  def client: ShuffleClient = ShuffleClient.get(app, host, port,
    SparkUtils.fromSparkConf(SparkEnv.get.conf), UserIdentifier(tenant, user))
}

// A reducer receives frames from multiple maps in arbitrary order. Include the map and
// monotonically increasing batch number in each hash so repeated rows remain distinct.
case class Proof(bytes: Long = 0, rows: Long = 0, high: Long = 0, low: Long = 0) {
  def +(that: Proof): Proof = Proof(Math.addExact(bytes, that.bytes),
    Math.addExact(rows, that.rows), high + that.high, low + that.low)
}

case class Receipt(map: Int, attempt: Int, reducers: Array[Proof])
case class Seal(shuffle: Int, first: Int, winners: Array[Int], totals: Array[Proof],
    locations: Array[Array[String]]) {
  def end: Int = first + winners.length
  def validate(reducers: Int): Unit = {
    require(shuffle > 0 && first >= 0 && winners.nonEmpty && winners.forall(_ >= 0))
    require(totals.length == reducers && locations.length == reducers)
    totals.indices.foreach { r =>
      val t = totals(r)
      require(t.bytes >= 0 && t.rows >= 0 && (t.rows > 0 || t == Proof()))
      require(t.rows == 0 || (t.bytes > 0 && locations(r).nonEmpty), s"Missing reducer $r")
    }
  }
}

object Codec {
  private val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
  def encode(value: Any): String = mapper.writeValueAsString(value)
  def decode[A](value: String, clazz: Class[A]): A = mapper.readValue(value, clazz)
}

object CelebornIO {
  private val MaxFrame = 16 * 1024 * 1024
  private val TargetFrame = 128 * 1024
  private val Header = 16
  private val Footer = 32

  private def checksum(frame: Array[Byte]): Array[Byte] = {
    val sha = MessageDigest.getInstance("SHA-256")
    sha.update(frame, 0, frame.length - Footer)
    sha.digest()
  }

  // Verify before constructing any UnsafeRow pointing at a potentially damaged frame.
  private[ha] def sign(frame: Array[Byte]): Proof = {
    val hash = checksum(frame)
    System.arraycopy(hash, 0, frame, frame.length - Footer, Footer)
    proof(frame)
  }

  private def proof(frame: Array[Byte]): Proof = {
    val data = ByteBuffer.wrap(frame)
    val hash = data.position(frame.length - Footer)
    Proof(frame.length, data.getInt(12), hash.getLong, hash.getLong)
  }

  private final class Buffer {
    val bytes = new ByteArrayOutputStream()
    val out = new DataOutputStream(bytes)
    var count = 0
    bytes.write(new Array[Byte](Header))
  }

  /** Each range has a new Celeborn ID and a dense, range-local map index. */
  def write(endpoint: Endpoint, shuffle: Int, first: Int, maps: Int,
      layout: Partitioning, attrs: Seq[Attribute], context: TaskContext,
      rows: Iterator[InternalRow]): Receipt = {
    val client = endpoint.client
    val map = context.partitionId() - first
    val attempt = Math.toIntExact(context.taskAttemptId())
    val reducers = layout.numPartitions
    val toUnsafe = UnsafeProjection.create(attrs, attrs)
    val partition = layout match {
      case hash: HashPartitioning =>
        val projection = UnsafeProjection.create(Seq(hash.partitionIdExpression), attrs)
        (row: InternalRow) => projection(row).getInt(0)
      case SinglePartition => (_: InternalRow) => 0
      case other => throw new IllegalArgumentException(other.toString)
    }
    val buffers = new java.util.LinkedHashMap[Int, Buffer](64, 0.75f, true)
    val totals = Array.fill(reducers)(Proof())
    var sequence = 0
    def flush(reducer: Int): Unit = {
      val buffer = buffers.remove(reducer)
      buffer.bytes.write(new Array[Byte](Footer))
      val frame = buffer.bytes.toByteArray
      ByteBuffer.wrap(frame).putInt(frame.length).putInt(map).putInt(sequence).putInt(buffer.count)
      sequence = Math.incrementExact(sequence)
      totals(reducer) = totals(reducer) + sign(frame)
      val sent = client.pushData(shuffle, map, attempt, reducer, frame, 0, frame.length, maps, reducers)
      require(sent > 0, s"Celeborn rejected shuffle $shuffle map $map")
      context.taskMetrics().shuffleWriteMetrics.incBytesWritten(sent)
      context.taskMetrics().shuffleWriteMetrics.incRecordsWritten(buffer.count)
    }

    try {
      rows.foreach { row =>
        val reducer = partition(row)
        val value = toUnsafe(row)
        val size = value.getSizeInBytes
        require(size <= MaxFrame - Header - Footer - 4, "Row exceeds the protected exchange frame limit")
        if (!buffers.containsKey(reducer) && buffers.size() >= 64)
          flush(buffers.keySet().iterator().next())
        if (buffers.containsKey(reducer) && buffers.get(reducer).bytes.size() + 4 + size > TargetFrame)
          flush(reducer)
        val b = buffers.computeIfAbsent(reducer, _ => new Buffer)
        b.out.writeInt(size)
        b.out.write(value.getBytes)
        b.count += 1
        if (b.bytes.size() >= TargetFrame) flush(reducer)
      }
      while (!buffers.isEmpty) flush(buffers.keySet().iterator().next())
      client.mapperEnd(shuffle, map, attempt, maps, reducers)
      Receipt(map, attempt, totals)
    } finally client.cleanup(shuffle, map, attempt)
  }

  /** updateFileGroup waits for final commit. An unregistered shuffle can return empty
    * groups. Require an exact vector of accepted Spark attempts, even for empty maps. */
  def seal(endpoint: Endpoint, id: Int, first: Int, reducers: Int, receipts: Array[Receipt]): Seal = {
    val groups = endpoint.client.updateFileGroup(id, 0)
    require(groups.mapAttempts != null && groups.mapAttempts.length == receipts.length)
    val totals = Array.fill(reducers)(Proof())
    receipts.zipWithIndex.foreach { case (receipt, i) =>
      require(receipt.map == i && groups.mapAttempts(i) == receipt.attempt,
        s"Celeborn winner differs for shuffle $id map $i")
      totals.indices.foreach(r => totals(r) = totals(r) + receipt.reducers(r))
    }
    // Only full reducer reads are supported. Do not publish an ambiguous retry history.
    require(groups.pushFailedBatches == null || groups.pushFailedBatches.isEmpty,
      "Failed-batch exclusions require a new generation")
    val locations = Array.tabulate(reducers) { r =>
      Option(groups.partitionGroups.get(r)).toSeq.flatMap(_.asScala).map { location =>
        Base64.getEncoder.encodeToString(PbSerDeUtils.toPbPartitionLocation(location).toByteArray)
      }.sorted.toArray
    }
    val result = Seal(id, first, groups.mapAttempts.clone(), totals, locations)
    result.validate(reducers)
    result
  }

  // Keep a single completion callback per task, even for large coalesced reads.
  final class Reader(endpoint: Endpoint, fields: Int, context: TaskContext) {
    private lazy val client = endpoint.client
    private val stats = context.taskMetrics().createTempShuffleReadMetrics()
    private val metrics = new MetricsCallback {
      override def incBytesRead(bytes: Long): Unit = stats.incRemoteBytesRead(bytes)
      override def incReadTime(time: Long): Unit = stats.incFetchWaitTime(time)
    }
    private var active: Option[Frames] = None
    private var shuffle = 0

    private def checked[A](f: => A): A = try f catch {
      case NonFatal(e) => throw new java.io.IOException(s"HA_READ_FAILED[$shuffle]", e)
    }

    context.addTaskCompletionListener[Unit] { task =>
      try active.foreach { rows =>
        try {
          if (!task.isFailed() && !task.isInterrupted()) checked {
            while (rows.hasNext) rows.next()
          }
        } finally rows.close()
      } finally context.taskMetrics().mergeShuffleReadMetrics()
    }

    def read(seal: Seal, reducer: Int): Iterator[InternalRow] = {
      val target = seal.totals(reducer)
      if (target == Proof()) return Iterator.empty
      shuffle = seal.shuffle
      checked {
        val files = new ArrayList(seal.locations(reducer).map { encoded =>
          val loc = PbSerDeUtils.fromPbPartitionLocation(
            PbPartitionLocation.parseFrom(Base64.getDecoder.decode(encoded)))
          require(loc.getId == reducer)
          loc
        }.toList.asJava)
        require(!files.isEmpty, "Expected non-empty reducer")
        val stream = client.readPartition(shuffle, shuffle, reducer,
          context.attemptNumber(), context.taskAttemptId(), 0, Int.MaxValue,
          null, files, null, null, null, seal.winners, metrics, true)
        val frames = new Frames(stream, fields, target)
        active = Some(frames)
        new Iterator[InternalRow] {
          override def hasNext: Boolean = checked {
            val more = frames.hasNext
            if (!more) active = None
            more
          }
          override def next(): InternalRow = checked {
            val row = frames.next()
            stats.incRecordsRead(1)
            row
          }
        }
      }
    }
  }

  private[ha] class Frames(input: InputStream, fields: Int, target: Proof) extends Iterator[InternalRow] {
    private val in = new DataInputStream(input)
    private var actual = Proof()
    private var frame: ByteBuffer = _
    private var remaining = 0
    private var ended = false
    def close(): Unit = in.close()
    override def hasNext: Boolean = {
      if (remaining > 0) return true
      if (ended) return false
      require(frame == null || !frame.hasRemaining, "Trailing frame bytes")
      val b = in.read()
      if (b == -1) {
        ended = true
        in.close()
        require(actual == target, "Incomplete or corrupt Celeborn reducer")
        false
      } else {
        val length = (b << 24) | (in.readUnsignedByte() << 16) |
          (in.readUnsignedByte() << 8) | in.readUnsignedByte()
        require(length > Header + Footer && length <= MaxFrame, "Invalid frame length")
        frame = ByteBuffer.allocate(length)
        frame.putInt(length)
        in.readFully(frame.array(), 4, length - 4)
        val digest = new Array[Byte](Footer)
        frame.position(length - Footer)
        frame.get(digest)
        require(MessageDigest.isEqual(checksum(frame.array()), digest), "Corrupt shuffle frame")
        frame.limit(length - Footer)
        frame.position(12)
        remaining = frame.getInt()
        require(remaining > 0 && remaining <= frame.remaining() / 4)
        actual = actual + proof(frame.array())
        require(actual.bytes <= target.bytes && actual.rows <= target.rows)
        true
      }
    }
    override def next(): InternalRow = {
      if (!hasNext) throw new NoSuchElementException
      val size = frame.getInt()
      require(size >= UnsafeRow.calculateBitSetWidthInBytes(fields) + 8 * fields &&
        size % 8 == 0 && size <= frame.remaining())
      val row = new UnsafeRow(fields)
      row.pointTo(frame.array(), org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET.toLong +
        frame.position(), size)
      frame.position(frame.position() + size)
      remaining -= 1
      row
    }
  }
}
