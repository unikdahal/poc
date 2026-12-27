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
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition}

case class Endpoint(app: String, host: String, port: Int, tenant: String, user: String, key: KeyRef) {
  def client: ShuffleClient = Endpoint.acquire(this, TaskContext.get())
  def taskClient(ctx: TaskContext): ShuffleClient = Endpoint.acquire(this, ctx)
}

/** The fork caches clients by application id in each JVM. A long-lived engine
  * must release just its own client. Active tasks pin the endpoint, including
  * reads from native callback threads where TaskContext.get() is unavailable. */
object Endpoint {
  import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
  private class Entry(val endpoint: Endpoint, val client: ShuffleClient, val driver: Boolean) {
    val tasks = scala.collection.mutable.Set.empty[Long]
    var lastUse = System.nanoTime()
    var closing = false
  }
  private val clients = new ConcurrentHashMap[String, Entry]()
  private val cleanup = org.apache.spark.util.ThreadUtils.newDaemonSingleThreadScheduledExecutor("ha-client-cleanup")
  cleanup.scheduleWithFixedDelay(new Runnable {
    override def run(): Unit = clients.keySet().asScala.foreach { id =>
      try clients.computeIfPresent(id, (_, entry) => {
        if (!entry.driver && entry.tasks.isEmpty &&
            System.nanoTime() - entry.lastUse > TimeUnit.SECONDS.toNanos(30)) remove(entry)
        else entry
      }) catch { case NonFatal(e) =>
        System.err.println(s"HA CLIENT_CLEANUP_FAILED cause=${e.getClass.getName}")
      }
    }
  }, 15L, 15L, TimeUnit.SECONDS)

  private def remove(entry: Entry): Entry = {
    ShuffleClient.removeInstance(entry.client)
    null
  }

  private def acquire(ep: Endpoint, ctx: TaskContext): ShuffleClient = {
    require(ep.port > 0 && ep.host.nonEmpty, "No live Celeborn manager")
    val entry = clients.compute(ep.app, (_, old) => {
      if (old != null && old.endpoint != ep) {
        require(old.tasks.isEmpty, "Old Celeborn endpoint still has active tasks")
        remove(old)
      }
      val current = if (old != null && old.endpoint == ep) old else {
        val env = SparkEnv.get
        val conf = Batch.clientSettings(env.conf)
        require(!conf.authEnabledOnClient || ep.app.matches("ha[0-9a-f]{32}t[1-9][0-9]*"),
          "Authenticated Celeborn requires a term-specific application")
        val client = ShuffleClient.get(ep.app, ep.host, ep.port,
          conf, UserIdentifier(ep.tenant, ep.user))
        new Entry(ep, client, env.executorId == "driver")
      }
      require(!current.closing, "Retired Celeborn endpoint")
      if (ctx != null && current.tasks.add(ctx.taskAttemptId())) {
        ctx.addTaskCompletionListener[Unit] { _ =>
          clients.computeIfPresent(ep.app, (_, held) => {
            if (held eq current) {
              held.tasks.remove(ctx.taskAttemptId())
              held.lastUse = System.nanoTime()
            }
            if (held.closing && held.tasks.isEmpty) remove(held) else held
          })
        }
      }
      current
    })
    entry.client
  }

  private[ha] def release(ep: Endpoint): Unit = {
    clients.computeIfPresent(ep.app, (_, entry) => {
      if (entry.endpoint == ep) entry.closing = true
      if (entry.closing && entry.tasks.isEmpty) remove(entry) else entry
    })
  }
}

// A reducer receives frames from multiple maps in arbitrary order. Include the map and
// monotonically increasing batch number in each hash so repeated rows remain distinct.
case class Proof(bytes: Long = 0, rows: Long = 0, high: Long = 0, low: Long = 0) {
  def +(that: Proof): Proof = Proof(Math.addExact(bytes, that.bytes),
    Math.addExact(rows, that.rows), high + that.high, low + that.low)
}

case class Receipt(map: Int, attempt: Int, reducers: Array[Proof],
    blocks: Option[Array[CapturedBlock]] = None)

/** Spark invokes the result handler once per accepted map. Fold each vector immediately
  * so that retained state scales with maps + reducers plus one capped encrypted pack. */
private[ha] final class Receipts(maps: Int, reducers: Int, perMap: Int = 0, direct: Boolean = false) {
  require(!direct || perMap > 0)
  // Reference the same ciphertext. Retain neither the per-map proof vectors
  // nor any copies of packets from speculative losers.
  private val pending = scala.collection.mutable.ArrayBuffer.empty[(Int, Array[CapturedBlock])]
  private val capture = if (perMap > 0) Some(new InlineArchive(maps, reducers, perMap)) else None
  def inline: Option[InlineArchive] = capture.filter(_.ready)
  val attempts: Array[Int] = Array.fill(maps)(-1)
  val totals: Array[Proof] = Array.fill(reducers)(Proof())

  def accept(index: Int, receipt: Receipt): Unit = {
    require(index == receipt.map && attempts(index) == -1 && receipt.attempt >= 0)
    require(receipt.reducers.length == totals.length)
    capture.foreach(_.accept(receipt))
    if (direct) receipt.blocks.foreach(blocks => pending += ((index, blocks)))
    attempts(index) = receipt.attempt
    var r = 0
    while (r < totals.length) {
      if (receipt.reducers(r).rows > 0) totals(r) = totals(r) + receipt.reducers(r)
      r += 1
    }
  }
  /** A small map made no worker submission. Once a sibling spills, finish
    * those accepted maps in the same physical shuffle before normal sealing.
    * A failed handoff abandons the generation. No producer is resubmitted. */
  def commit(endpoint: Endpoint, id: Int, first: Int): Seal = {
    require(attempts.forall(_ >= 0))
    if (direct && inline.isDefined) {
      require(pending.size == maps)
      // No remote file group exists. This seal may only be consumed after
      // Archive.persist has authenticated every frame and attached a pack.
      Seal(id, first, attempts, totals, Array.empty)
    } else {
      if (pending.nonEmpty) {
        println(s"HA SPILL maps=$maps pending=${pending.size} nonempty=${pending.count(_._2.nonEmpty)}")
        val client = endpoint.client
        client.getPartitionLocation(id, maps, reducers)
        pending.foreach { case (map, blocks) =>
          val attempt = attempts(map)
          try {
            blocks.foreach(block => NativeFrames.sendCaptured(client, id, map, attempt, maps, reducers, block))
            client.mapperEnd(id, map, attempt, maps, reducers)
          } finally client.cleanup(id, map, attempt)
        }
      }
      CelebornIO.seal(endpoint, id, first, reducers, this)
    }
  }

  def verify(winners: Array[Int]): Unit = {
    require(attempts.forall(_ >= 0) && java.util.Arrays.equals(attempts, winners),
      "Celeborn winners differ from Spark's accepted map attempts")
  }
}

case class Seal(shuffle: Int, first: Int, winners: Array[Int], totals: Array[Proof],
    locations: Array[Array[String]], archive: Option[Archive] = None,
    locationDigest: String = "") {
  def durable: Seal = {
    require(archive.isDefined)
    copy(locations = Array.empty, locationDigest = Codec.digest(locations))
  }

  /** Never change data sources halfway through a fetch. A durable seal loses its
    * live locations on publication, while retained-only seals never need a pack. */
  def useArchive(application: String, retry: Boolean): Boolean =
    archive.exists(a => locations.isEmpty || a.app != application || retry)

  def end: Int = first + winners.length
  def validate(reducers: Int): Unit = {
    require(shuffle > 0 && first >= 0 && winners.nonEmpty && winners.forall(_ >= 0))
    archive.foreach(_.validate(totals))
    val archived = locations.isEmpty && archive.isDefined && locationDigest.matches("[a-f0-9]{64}")
    require(totals.length == reducers && (archived || locations.length == reducers))
    totals.indices.foreach { r =>
      val t = totals(r)
      require(t.bytes >= 0 && t.rows >= 0 && (t.rows > 0 || t == Proof()))
      require(t.rows == 0 || (t.bytes > 0 && (archived || locations(r).nonEmpty)), s"Missing reducer $r")
    }
  }
}

object Codec {
  private val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
  def encode(value: Any): String = mapper.writeValueAsString(value)
  def digest(value: Any): String = {
    val sha = MessageDigest.getInstance("SHA-256")
    mapper.writeValue(new java.security.DigestOutputStream(java.io.OutputStream.nullOutputStream(), sha), value)
    java.util.HexFormat.of().formatHex(sha.digest())
  }
  def decode[A](value: String, clazz: Class[A]): A = mapper.readValue(value, clazz)
}

object CelebornIO {
  private val MaxFrame = FrameCipher.Max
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

  private[ha] def authorize(ctx: TaskContext): Unit = {
    val env = SparkEnv.get
    if (env.conf.getBoolean("spark.speculation", false) &&
        !env.outputCommitCoordinator.canCommit(ctx.stageId(), ctx.stageAttemptNumber(),
          ctx.partitionId(), ctx.attemptNumber())) {
      throw new org.apache.spark.executor.CommitDeniedException("Losing shuffle attempt",
        ctx.stageId(), ctx.partitionId(), ctx.attemptNumber())
    }
  }

  /** Each range has a new Celeborn ID and a dense, range-local map index. */
  def write(endpoint: Endpoint, shuffle: Int, first: Int, maps: Int,
      layout: Partitioning, attrs: Seq[Attribute], context: TaskContext,
      rows: Iterator[InternalRow], bounds: Option[org.apache.spark.Partitioner] = None): Receipt = {
    val client = endpoint.client
    val map = context.partitionId() - first
    val attempt = Math.toIntExact(context.taskAttemptId())
    val reducers = layout.numPartitions
    val toUnsafe = UnsafeProjection.create(attrs, attrs)
    val partition = layout match {
      case hash: HashPartitioning =>
        val projection = UnsafeProjection.create(Seq(hash.partitionIdExpression), attrs)
        (row: InternalRow) => projection(row).getInt(0)
      case range: org.apache.spark.sql.catalyst.plans.physical.RangePartitioning =>
        val projection = UnsafeProjection.create(range.ordering.map(_.child), attrs)
        val partitioner = bounds.get
        (row: InternalRow) => partitioner.getPartition(projection(row))
      case SinglePartition => (_: InternalRow) => 0
      case other => throw new IllegalArgumentException(other.toString)
    }
    val buffers = new java.util.LinkedHashMap[Int, Buffer](64, 0.75f, true)
    // Allocate lazily and flush the largest active buffer at the task budget.
    // A cold reducer keeps its rows even when thousands of others become active.
    val budget = SparkEnv.get.conf.getSizeAsBytes("spark.ha.rowBufferBytes", "64m")
    require(budget >= TargetFrame && budget <= 1024L * 1024 * 1024)
    var buffered = 0L
    val threshold = TargetFrame
    val crypto = endpoint.key.cipher(endpoint.app, shuffle)
    val totals = Array.fill(reducers)(Proof())
    var sequence = 0
    def flush(reducer: Int): Unit = {
      val buffer = buffers.remove(reducer)
      buffered -= buffer.bytes.size()
      buffer.bytes.write(new Array[Byte](Footer))
      val frame = buffer.bytes.toByteArray
      ByteBuffer.wrap(frame).putInt(frame.length).putInt(map).putInt(sequence).putInt(buffer.count)
      totals(reducer) = totals(reducer) + sign(frame)
      val packet = crypto.encode(frame, reducer, context.taskAttemptId(), sequence)
      sequence = Math.incrementExact(sequence)
      val sent = client.pushData(shuffle, map, attempt, reducer, packet, 0, packet.length, maps, reducers)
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
        if (buffers.containsKey(reducer) && buffers.get(reducer).bytes.size() + 4 + size > threshold)
          flush(reducer)
        while (buffered + Header + 4L + size > budget && !buffers.isEmpty) {
          // Sample the cold end of the access-ordered map to bound eviction cost.
          val cold = buffers.entrySet().iterator().asScala.take(16)
          flush(cold.maxBy(_.getValue.bytes.size()).getKey)
        }
        val b = buffers.computeIfAbsent(reducer, _ => { buffered += Header; new Buffer })
        buffered += 4L + size
        b.out.writeInt(size)
        b.out.write(value.getBytes)
        b.count += 1
        if (b.bytes.size() >= threshold) flush(reducer)
      }
      while (!buffers.isEmpty) flush(buffers.keySet().iterator().next())
      authorize(context)
      // A nonempty push waits for registration. Empty maps must explicitly
      // cross the same barrier before MapperEnd, including on other executors.
      if (sequence == 0) client.getPartitionLocation(shuffle, maps, reducers)
      client.mapperEnd(shuffle, map, attempt, maps, reducers)
      Receipt(map, attempt, totals)
    } finally client.cleanup(shuffle, map, attempt)
  }

  /** updateFileGroup waits for final commit. An unregistered shuffle can return empty
    * groups. Require an exact vector of accepted Spark attempts, even for empty maps. */
  private[ha] def seal(endpoint: Endpoint, id: Int, first: Int, reducers: Int,
      receipts: Receipts): Seal = {
    val groups = endpoint.client.updateFileGroup(id, 0)
    receipts.verify(groups.mapAttempts)
    val totals = receipts.totals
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

  private[ha] val noMetrics = new MetricsCallback {
    override def incBytesRead(bytes: Long): Unit = ()
    override def incReadTime(time: Long): Unit = ()
  }

  private[ha] def stream(client: ShuffleClient, seal: Seal, reducer: Int,
      context: TaskContext, metrics: MetricsCallback): InputStream = {
    val shuffle = seal.shuffle
    val files = new ArrayList(seal.locations(reducer).map { encoded =>
      val loc = PbSerDeUtils.fromPbPartitionLocation(
        PbPartitionLocation.parseFrom(Base64.getDecoder.decode(encoded)))
      require(loc.getId == reducer)
      loc
    }.toList.asJava)
    require(!files.isEmpty, "Expected non-empty reducer")
    client.readPartition(shuffle, shuffle, reducer,
      context.attemptNumber(), context.taskAttemptId(), 0, Int.MaxValue,
      null, files, null, null, null, seal.winners, metrics, true)
  }

  // Keep a single completion callback per task, even for large coalesced reads.
  final class Reader(endpoint: Endpoint, fields: Int, context: TaskContext,
      conf: org.apache.hadoop.conf.Configuration) {
    private val cursor = new Storage.PackCursor(conf, context)
    private lazy val client = endpoint.client
    private val stats = context.taskMetrics().createTempShuffleReadMetrics()
    private val metrics = new MetricsCallback {
      override def incBytesRead(bytes: Long): Unit = stats.incRemoteBytesRead(bytes)
      override def incReadTime(time: Long): Unit = stats.incFetchWaitTime(time)
    }
    private var active: Option[Frames] = None
    private var shuffle = 0
    private var fromArchive = false

    private def checked[A](f: => A): A = try f catch {
      case NonFatal(e) =>
        val marker = if (fromArchive) "HA_ARCHIVE_FAILED" else "HA_LIVE_READ_FAILED"
        throw new java.io.IOException(s"$marker[$shuffle]", e)
    }

    context.addTaskCompletionListener[Unit] { task =>
      try active.foreach { rows =>
        try {
          if (!task.isFailed() && !task.isInterrupted()) checked {
            rows.verifyRemaining()
          }
        } finally rows.close()
      } finally context.taskMetrics().mergeShuffleReadMetrics()
    }

    def read(seal: Seal, reducer: Int): Iterator[InternalRow] = {
      val target = seal.totals(reducer)
      if (target == Proof()) return Iterator.empty
      shuffle = seal.shuffle
      val app = seal.archive.fold(endpoint.app)(_.app)
      fromArchive = seal.useArchive(endpoint.app, context.attemptNumber() > 0)
      val crypto = endpoint.key.cipher(app, shuffle)
      checked {
        val input = if (fromArchive) seal.archive.get.open(cursor, reducer)
          else stream(client, seal, reducer, context, metrics)
        val frames = new Frames(input, fields, target, Some(crypto), reducer, Some(seal.winners))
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

  private[ha] class Frames(input: InputStream, fields: Int, target: Proof,
      crypto: Option[FrameCipher] = None, reducer: Int = 0,
      winners: Option[Array[Int]] = None,
      packets: Option[Iterator[Array[Byte]]] = None) extends Iterator[InternalRow] {
    require(packets.isEmpty || (crypto.isDefined && winners.isDefined && fields == NativeFrames.Block))
    private val hasher = MessageDigest.getInstance("SHA-256")
    private val digest = new Array[Byte](Footer)
    private val expected = new Array[Byte](Footer)
    private val in = new DataInputStream(input)
    private var actual = Proof()
    private var frame: ByteBuffer = _
    private var remaining = 0
    private var ended = false
    def close(): Unit = in.close()
    private def nextFrame(): ByteBuffer = packets match {
      case Some(it) =>
        if (!it.hasNext) null
        else ByteBuffer.wrap(crypto.get.decodePacket(it.next(), reducer,
          target.bytes - actual.bytes, winners.get))
      case None =>
        val b = in.read()
        if (b == -1) null
        else crypto match {
          case Some(c) => ByteBuffer.wrap(c.decodeFrame(in, b, reducer, target.bytes - actual.bytes,
            Some(fields == NativeFrames.Block), winners))
          case None =>
            val size = (b << 24) | (in.readUnsignedByte() << 16) |
              (in.readUnsignedByte() << 8) | in.readUnsignedByte()
            require(size > Header + Footer && size <= MaxFrame, "Invalid frame length")
            val data = ByteBuffer.allocate(size).putInt(size)
            in.readFully(data.array(), 4, size - 4)
            data
        }
    }
    override def hasNext: Boolean = {
      if (remaining > 0) return true
      if (ended) return false
      require(frame == null || !frame.hasRemaining, "Trailing frame bytes")
      frame = nextFrame()
      if (frame == null) {
        ended = true
        in.close()
        require(actual == target, "Incomplete or corrupt Celeborn reducer")
        false
      } else {
        val length = frame.capacity()
        require(length > Header + Footer && length <= MaxFrame, "Invalid frame length")
        frame.position(length - Footer)
        frame.get(digest)
        hasher.update(frame.array(), 0, length - Footer)
        require(hasher.digest(expected, 0, Footer) == Footer &&
          MessageDigest.isEqual(expected, digest), "Corrupt shuffle frame")
        frame.limit(length - Footer)
        frame.position(12)
        remaining = frame.getInt()
        require(remaining > 0 && remaining <= frame.remaining() / 4)
        actual = actual + proof(frame.array())
        require(actual.bytes <= target.bytes && actual.rows <= target.rows)
        true
      }
    }
    private def rowSize(): Int = {
      val size = frame.getInt()
      if (fields == NativeFrames.Block) {
        require(remaining == 1 && size == frame.remaining() && size >= 20,
          "Invalid native shuffle block")
      } else require(size >= UnsafeRow.calculateBitSetWidthInBytes(fields) + 8 * fields &&
        size % 8 == 0 && size <= frame.remaining())
      size
    }

    def nextBlock(): ByteBuffer = {
      require(fields == NativeFrames.Block && hasNext)
      val length = rowSize()
      val block = frame.slice().order(java.nio.ByteOrder.LITTLE_ENDIAN)
      require(block.getLong(0) == length - 8L, "Invalid Comet block length")
      frame.position(frame.limit())
      remaining -= 1
      block
    }

    def verifyRemaining(): Unit = while (hasNext) {
      if (fields == NativeFrames.Block) nextBlock()
      else {
        val size = rowSize()
        frame.position(frame.position() + size)
        remaining -= 1
      }
    }

    override def next(): InternalRow = {
      if (!hasNext) throw new NoSuchElementException
      val size = rowSize()
      val row = new UnsafeRow(fields)
      row.pointTo(frame.array(), org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET.toLong +
        frame.position(), size)
      frame.position(frame.position() + size)
      remaining -= 1
      row
    }
  }
}
