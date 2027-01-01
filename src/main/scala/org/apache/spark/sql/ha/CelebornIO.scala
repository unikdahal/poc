package org.apache.spark.sql.ha

import java.io.{ByteArrayOutputStream, DataInputStream, DataOutputStream, InputStream}
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.{ArrayList, Base64}
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.celeborn.client.{RetainedTaskClient, ShuffleClient, ShuffleClientImpl}
import org.apache.celeborn.client.read.MetricsCallback
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.protocol.PbPartitionLocation
import org.apache.celeborn.common.util.PbSerDeUtils
import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition}

private[ha] case class TaskRoute(producer: String, shuffle: Int, maps: Int, primary: Array[Byte]) {
  def install(ep: Endpoint, id: Int, count: Int, destination: ShuffleClient): Unit = {
    require(ep.schedulerWinners && producer == ep.app && shuffle == id && maps == count,
      "Task registration does not belong to this range")
    val location = PbSerDeUtils.fromPbPartitionLocation(PbPartitionLocation.parseFrom(primary))
    destination.asInstanceOf[RetainedTaskClient].seedSingle(producer, id, location)
  }
}

case class Endpoint(app: String, host: String, port: Int, tenant: String, user: String, key: KeyRef,
    wrapped: String = "", schedulerWinners: Boolean = false, taskRoutes: Boolean = false) {
  require(!taskRoutes || schedulerWinners)
  private[ha] def singleRoute(id: Int, maps: Int): TaskRoute = {
    require(schedulerWinners)
    val locations = client.getPartitionLocation(id, maps, 1)
    require(locations.size == 1 && locations.containsKey(0), "Missing registered primary")
    TaskRoute(app, id, maps, PbSerDeUtils.toPbPartitionLocation(locations.get(0)).toByteArray)
  }
  require(!schedulerWinners || wrapped.nonEmpty, "Scheduler election requires a retained credential")
  private[ha] def finish(client: ShuffleClient, shuffle: Int, map: Int, attempt: Int,
      maps: Int, reducers: Int, empty: Boolean): Unit = {
    if (schedulerWinners) {
      // Empty attempts need no worker channel. The driver always joins
      // registration before the election, even for a fully empty stage.
      client.asInstanceOf[ShuffleClientImpl].drainRetainedAttempt(shuffle, map, attempt)
    } else {
      if (empty) client.getPartitionLocation(shuffle, maps, reducers)
      client.mapperEnd(shuffle, map, attempt, maps, reducers)
    }
  }
  override def toString: String = s"Endpoint($app,$host,$port)"
  def client: ShuffleClient = Endpoint.acquire(this, TaskContext.get()).client
  def taskClient(ctx: TaskContext): ShuffleClient = Endpoint.acquire(this, ctx).client
  private[ha] def registerSingle(id: Int, maps: Int, local: Boolean): Unit = {
    val destination = client
    if (local && wrapped.nonEmpty && SparkEnv.get.conf.getBoolean("spark.ha.overlapPushHandshake", true))
      destination.asInstanceOf[ShuffleClientImpl].warmRetainedPush(id, maps)
    else destination.getPartitionLocation(id, maps, 1)
    ()
  }
  private[ha] def task(ctx: TaskContext): Endpoint.TaskBinding = {
    require(ctx != null, "Missing shuffle task")
    Endpoint.acquire(this, ctx)
  }
}

/** The fork caches clients by application id in each JVM. A long-lived engine
  * must release just its own client. Active tasks pin the endpoint, including
  * reads from native callback threads where TaskContext.get() is unavailable. */
object Endpoint {
  import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
  // A deserialized task has a new KeyRef. Use the reference already verified
  // by this endpoint's wrap/unwrap, after matching the entire endpoint. Only
  // immutable key material is shared. Every task has its own cipher and MAC.
  private[ha] final class TaskBinding(val client: ShuffleClient, key: KeyRef) {
    def cipher(producer: String, shuffle: Int): FrameCipher = key.cipher(producer, shuffle)
  }
  private class Entry(val endpoint: Endpoint, val client: ShuffleClient, val driver: Boolean) {
    val binding = new TaskBinding(client, endpoint.key)
    val tasks = scala.collection.mutable.Set.empty[Long]
    var lastUse = System.nanoTime()
    var closing = false
  }
  private val clients = new ConcurrentHashMap[String, Entry]()
  // An executor used to keep every operation's clients for 30–45 seconds.
  // Limit idle credentials and associated channels independently of the
  // submission rate. The task set changes only inside the per-app map lock.
  private val idle = new java.util.LinkedHashMap[String, Entry]()
  private val cleanup = org.apache.spark.util.ThreadUtils.newDaemonSingleThreadScheduledExecutor("ha-client-cleanup")
  private val IdleNanos = TimeUnit.SECONDS.toNanos(3)
  private val IdleLimit = 8

  private[ha] def cold(ep: Endpoint): Boolean = ep.wrapped.nonEmpty &&
    !clients.containsKey(ep.app) && SparkEnv.get.executorId != "driver" &&
    SparkEnv.get.conf.getBoolean("spark.ha.overlapPushHandshake", true)
  private[ha] def activeClients: Int = clients.size()
  private[ha] def idleClients: Int = idle.synchronized(idle.size())
  private def forget(entry: Entry): Unit = idle.synchronized {
    idle.remove(entry.endpoint.app, entry)
  }
  private def trim(): Unit = {
    var more = true
    while (more) {
      val candidate = idle.synchronized {
        val iterator = idle.values().iterator()
        if (!iterator.hasNext) None else {
          val oldest = iterator.next()
          if (idle.size() <= IdleLimit && System.nanoTime() - oldest.lastUse < IdleNanos) None
          else {
            iterator.remove()
            Some(oldest)
          }
        }
      }
      // Never acquire a map bin under the idle lock. A task can have
      // reacquired or even replaced the client since candidate selection.
      candidate match {
        case None => more = false
        case Some(old) =>
          clients.computeIfPresent(old.endpoint.app, (_, current) => {
            if ((old eq current) && current.tasks.isEmpty && !current.driver &&
                !idle.synchronized(idle.containsKey(current.endpoint.app))) {
              try remove(old) catch { case NonFatal(e) =>
                System.err.println(s"HA CLIENT_CLEANUP_FAILED cause=${e.getClass.getName}")
                null
              }
            } else current
          })
      }
    }
  }
  cleanup.scheduleWithFixedDelay(new Runnable {
    override def run(): Unit = trim()
  }, 1L, 1L, TimeUnit.SECONDS)

  private def remove(entry: Entry): Entry = {
    forget(entry)
    if (entry.endpoint.wrapped.nonEmpty) entry.client.shutdown()
    else ShuffleClient.removeInstance(entry.client)
    null
  }

  // Pin the driver's local RPC client before distributing this endpoint.
  // No RPC references or raw credentials enter the task closure.
  private[ha] def install(ep: Endpoint, client: ShuffleClient): Unit = {
    if (clients.putIfAbsent(ep.app, new Entry(ep, client, driver = true)) != null) {
      client.shutdown()
      throw new IllegalStateException("Duplicate retained driver endpoint")
    }
  }

  private def acquire(ep: Endpoint, ctx: TaskContext): TaskBinding = {
    require(ep.port > 0 && ep.host.nonEmpty, "No live Celeborn manager")
    val entry = clients.compute(ep.app, (_, old) => {
      if (old != null && old.endpoint != ep) {
        require(old.tasks.isEmpty, "Old Celeborn endpoint still has active tasks")
        remove(old)
      }
      val current = if (old != null && old.endpoint == ep) old else {
        val env = SparkEnv.get
        val conf = Batch.clientSettings(env.conf)
        require(conf.authEnabledOnClient == ep.wrapped.nonEmpty,
          "Retained shuffle authentication differs from the driver")
        val user = UserIdentifier(ep.tenant, ep.user)
        val client = if (conf.authEnabledOnClient) {
          val password = ep.key.unwrap(ep.app, ep.wrapped)
          if (ep.taskRoutes) new RetainedTaskClient(ep.app, conf, user, password, ep.host, ep.port)
          else {
            val dedicated = new ShuffleClientImpl(ep.app, conf, user, password)
            try {
              dedicated.setupLifecycleManagerRef(ep.host, ep.port)
              dedicated
            } catch {
              case t: Throwable => RunStore.preserve(t)(dedicated.shutdown()); throw t
            }
          }
        } else {
          val master = env.conf.get("spark.master")
          require(master == "local" || master.startsWith("local[") || master.startsWith("local-cluster["),
            "Distributed retained readers require SASL")
          ShuffleClient.get(ep.app, ep.host, ep.port, conf, user)
        }
        new Entry(ep, client, env.executorId == "driver")
      }
      require(!current.closing, "Retired Celeborn endpoint")
      if (ctx != null && current.tasks.add(ctx.taskAttemptId())) {
        if (!current.driver) forget(current)
        ctx.addTaskCompletionListener[Unit] { _ =>
          var pressure = false
          clients.computeIfPresent(ep.app, (_, held) => {
            if (held eq current) {
              held.tasks.remove(ctx.taskAttemptId())
              if (!held.driver && !held.closing && held.tasks.isEmpty) idle.synchronized {
                held.lastUse = System.nanoTime()
                idle.put(ep.app, held)
                pressure = idle.size() > IdleLimit
              }
            }
            if (held.closing && held.tasks.isEmpty) remove(held) else held
          })
          if (pressure) trim()
        }
      }
      current
    })
    entry.binding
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

case class Receipt(map: Int, attempt: Int, reducers: Array[Proof])

/** Fold winning task proofs immediately. No shuffle bytes travel via the driver. */
private[ha] final class Receipts(maps: Int, reducers: Int) {
  val attempts: Array[Int] = Array.fill(maps)(-1)
  val totals: Array[Proof] = Array.fill(reducers)(Proof())

  def accept(index: Int, receipt: Receipt): Unit = {
    require(index == receipt.map && attempts(index) == -1 && receipt.attempt >= 0)
    require(receipt.reducers.length == totals.length)
    attempts(index) = receipt.attempt
    var r = 0
    while (r < totals.length) {
      if (receipt.reducers(r).rows > 0) totals(r) = totals(r) + receipt.reducers(r)
      r += 1
    }
  }
  def commit(endpoint: Endpoint, id: Int, first: Int): Seal = {
    require(attempts.forall(_ >= 0))
    CelebornIO.seal(endpoint, id, first, reducers, this)
  }

  def verify(winners: Array[Int]): Unit = {
    require(attempts.forall(_ >= 0) && java.util.Arrays.equals(attempts, winners),
      "Celeborn winners differ from Spark's accepted map attempts")
  }
}

case class Seal(shuffle: Int, first: Int, winners: Array[Int], totals: Array[Proof],
    locations: Array[Array[String]], producer: String) {
  def end: Int = first + winners.length
  def validate(reducers: Int): Unit = {
    require(shuffle > 0 && first >= 0 && winners.nonEmpty && winners.forall(_ >= 0))
    require(producer != null && producer.nonEmpty, "Missing producer identity")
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
    val binding = endpoint.task(context)
    val client = binding.client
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
    val crypto = binding.cipher(endpoint.app, shuffle)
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
      endpoint.finish(client, shuffle, map, attempt, maps, reducers, sequence == 0)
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
    val result = Seal(id, first, groups.mapAttempts.clone(), totals, locations, endpoint.app)
    result.validate(reducers)
    result
  }

  private[ha] val noMetrics = new MetricsCallback {
    override def incBytesRead(bytes: Long): Unit = ()
    override def incReadTime(time: Long): Unit = ()
  }

  private[ha] def stream(endpoint: Endpoint, client: ShuffleClient, seal: Seal, reducer: Int,
      context: TaskContext, metrics: MetricsCallback): InputStream = {
    val shuffle = seal.shuffle
    val files = new ArrayList(seal.locations(reducer).map { encoded =>
      val loc = PbSerDeUtils.fromPbPartitionLocation(
        PbPartitionLocation.parseFrom(Base64.getDecoder.decode(encoded)))
      require(loc.getId == reducer)
      loc
    }.toList.asJava)
    require(!files.isEmpty, "Expected non-empty reducer")
    if (endpoint.wrapped.nonEmpty)
      return client.asInstanceOf[ShuffleClientImpl].readRetainedPartition(
        seal.producer, shuffle, reducer, context.attemptNumber(), context.taskAttemptId(),
        files, seal.winners, metrics)
    require(seal.producer == endpoint.app, "Unexpected local shuffle owner")
    client.readPartition(shuffle, shuffle, reducer,
      context.attemptNumber(), context.taskAttemptId(), 0, Int.MaxValue,
      null, files, null, null, null, seal.winners, metrics, true)
  }

  // Keep a single completion callback per task, even for large coalesced reads.
  final class Reader(endpoint: Endpoint, fields: Int, context: TaskContext) {
    private lazy val binding = endpoint.task(context)
    private val stats = context.taskMetrics().createTempShuffleReadMetrics()
    private val metrics = new MetricsCallback {
      override def incBytesRead(bytes: Long): Unit = stats.incRemoteBytesRead(bytes)
      override def incReadTime(time: Long): Unit = stats.incFetchWaitTime(time)
    }
    private var active: Option[Frames] = None
    private var shuffle = 0

    private def checked[A](f: => A): A = try f catch {
      case NonFatal(e) =>
        throw new java.io.IOException(s"HA_LIVE_READ_FAILED[$shuffle]", e)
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
      val crypto = binding.cipher(seal.producer, shuffle)
      checked {
        val input = stream(endpoint, binding.client, seal, reducer, context, metrics)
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
      winners: Option[Array[Int]] = None) extends Iterator[InternalRow] {
    private val hasher = MessageDigest.getInstance("SHA-256")
    private val digest = new Array[Byte](Footer)
    private val expected = new Array[Byte](Footer)
    private val in = new DataInputStream(input)
    private var actual = Proof()
    private var frame: ByteBuffer = _
    private var remaining = 0
    private var ended = false
    def close(): Unit = in.close()
    private def nextFrame(): ByteBuffer = {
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
