package org.apache.spark.sql.ha

import java.io.{IOException, InputStream}
import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal

import org.apache.comet.{CometShuffleReadFailureHandler, Native}
import org.apache.comet.shuffle.{CelebornMapOutputPusher, NativeShuffleFrames}
import org.apache.comet.vector.NativeUtil
import org.apache.spark.{Partition, SparkContext, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.comet.execution.shuffle.{NativeBatchDecoderIterator, RecoveryWriter}
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, ShufflePartitionSpec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.SerializableConfiguration

private[ha] object NativeFrames {
  // Distinguishes one opaque IPC block from an UnsafeRow frame during archive validation.
  val Block = -1
  private val Overhead = 16 + 4 + 32

  // Heap packets are immutable, and the transport retains a ByteBuffer view
  // until final release. No native handle or pooled buffer is involved here.
  private val heapRelease = new Runnable { def run(): Unit = () }
  def sendCaptured(client: org.apache.celeborn.client.ShuffleClient, id: Int, map: Int,
      attempt: Int, maps: Int, reducers: Int, block: CapturedBlock): Unit =
    require(client.pushRawData(id, map, attempt, block.reducer, ByteBuffer.wrap(block.packet),
      maps, reducers, heapRelease) > 0, "Celeborn rejected a deferred frame")

  def write(writer: RecoveryWriter, planId: Int, captureBytes: Int, direct: Boolean,
      remote: Endpoint, ticket: Option[SpillTicket], id: Int, first: Int, maps: Int,
      reducers: Int, ctx: TaskContext, input: Iterator[Product2[Int, ColumnarBatch]]): Receipt = {
    val pusher = new Pusher(remote, ticket, id, first, maps, reducers, ctx, captureBytes, direct)
    try {
      writer.write(ctx, input, planId, pusher)
      pusher.receipt
    } finally pusher.abort()
  }

  /** Comet invokes this callback from native worker threads. Never consult Spark's
    * task thread-local state here. A complete block is signed, encrypted and handed
    * to the client before releasing the borrowed native frame. */
  private final class Pusher(remote: Endpoint, ticket: Option[SpillTicket], id: Int, first: Int, maps: Int,
      reducers: Int, ctx: TaskContext, captureBytes: Int, direct: Boolean) extends CelebornMapOutputPusher {
    private val capture = new MapCapture(captureBytes)
    private var live = !direct
    // The client starts its RPC dispatchers with the creating thread's
    // class loader. Attached Comet workers do not inherit Spark's loader.
    // Normal maps acquire on the task thread. A direct overflow runs under
    // this same loader inside push(), with the explicit Spark task context.
    private val loader = Thread.currentThread().getContextClassLoader
    private var held = if (direct) null else remote.taskClient(ctx)
    private def client: org.apache.celeborn.client.ShuffleClient = {
      if (held == null) {
        require(direct && !ctx.isInterrupted())
        val endpoint = ticket.fold(remote)(_.resolve(remote))
        held = endpoint.taskClient(ctx)
      }
      held
    }
    private val crypto = remote.key.cipher(remote.app, id)
    private val map = ctx.partitionId() - first
    private val attempt = Math.toIntExact(ctx.taskAttemptId())
    private val totals = Array.fill(reducers)(Proof())
    private val sizes = new Array[Long](reducers)
    private val closed = new AtomicBoolean()
    private var sequence = 0
    private var committed = false

    override def numPartitions(): Int = reducers
    override def maxFrameBytes(): Int = 16 * 1024 * 1024 - Overhead
    override def frameCopies(): Int = 3
    override def acceptsNativeFrames(): Boolean = true
    override def pushNativeFrame(part: Int, frame: ByteBuffer, handle: Long, retained: Int): Unit =
      try push(part, frame.duplicate()) finally NativeShuffleFrames.release(handle)
    override def pushPartitionData(part: Int, bytes: Array[Byte], size: Int): Unit =
      push(part, ByteBuffer.wrap(bytes, 0, size))

    private def push(part: Int, block: ByteBuffer): Unit = synchronized {
      val thread = Thread.currentThread()
      val original = thread.getContextClassLoader
      if (original ne loader) thread.setContextClassLoader(loader)
      try pushFrame(part, block)
      finally if (original ne loader) thread.setContextClassLoader(original)
    }

    private def pushFrame(part: Int, block: ByteBuffer): Unit = {
      require(!closed.get && !committed && !ctx.isInterrupted() && part >= 0 && part < reducers)
      val length = block.remaining()
      require(length >= 20 && length <= maxFrameBytes())
      val capacity = length + Overhead + FrameCipher.Overhead
      def encode(packet: ByteBuffer): Unit = {
        val proof = crypto.encodeBlock(block, map, part, ctx.taskAttemptId(), sequence, packet)
        require(packet.remaining() == capacity)
        totals(part) = totals(part) + proof
        sizes(part) = Math.addExact(sizes(part), length.toLong)
        sequence = Math.incrementExact(sequence)
      }
      if (!live) {
        val slot = capture.reserve(part, capacity) { saved =>
          sendCaptured(client, id, map, attempt, maps, reducers, saved)
        }
        if (slot.isDefined) {
          encode(slot.get)
          return
        }
        live = true
      }
      val bytes = io.netty.buffer.PooledByteBufAllocator.DEFAULT.directBuffer(capacity, capacity)
      var handedOff = false
      try {
        val packet = bytes.nioBuffer(0, capacity)
        encode(packet)
        if (!direct) capture.add(part, packet)
        val destination = client
        val release = new Runnable { def run(): Unit = { bytes.release(); () } }
        // pushRawData owns release on every path including exception, zero and retry.
        handedOff = true
        require(destination.pushRawData(id, map, attempt, part, packet, maps, reducers, release) > 0,
          "Celeborn rejected a native frame")
      } finally if (!handedOff) bytes.release()
    }

    override def finish(): Array[Long] = synchronized {
      require(!closed.get && !committed && !ctx.isInterrupted())
      CelebornIO.authorize(ctx)
      if (live) {
        if (sequence == 0) client.getPartitionLocation(id, maps, reducers)
        client.mapperEnd(id, map, attempt, maps, reducers)
      }
      committed = true
      sizes
    }
    override def abort(): Unit = synchronized {
      if (closed.compareAndSet(false, true) && held != null) held.cleanup(id, map, attempt)
    }
    def receipt: Receipt = synchronized {
      require(committed)
      Receipt(map, attempt, totals, capture.result)
    }
  }

  /** At most one reducer stream and one decrypted IPC block are live per reader.
    * A short-circuit consumer still verifies the opened reducer at task completion. */
  private final class Blocks(remote: Endpoint, pieces: Iterator[(Seal, Int)], ctx: TaskContext,
      conf: SerializableConfiguration, cached: Map[Int, Array[Array[Byte]]]) extends InputStream with CometShuffleReadFailureHandler {
    private val cursor = new Storage.PackCursor(conf.value, ctx)
    private lazy val client = remote.taskClient(ctx)
    private var frames: CelebornIO.Frames = _
    private var block = ByteBuffer.allocate(0)
    private var id = 0
    private var previous: Seal = _
    private var key: FrameCipher = _
    private var archive = false
    private var closed = false

    override def onShuffleReadFailure(cause: Throwable): Unit = {
      val marker = if (archive) "HA_ARCHIVE_FAILED" else "HA_LIVE_READ_FAILED"
      throw new IOException(s"$marker[$id]", cause)
    }

    private def availableBlock(): Boolean = {
      while (!block.hasRemaining) {
        if (frames != null && frames.hasNext) block = frames.nextBlock()
        else {
          frames = null
          if (!pieces.hasNext) return false
          val (seal, reducer) = pieces.next()
          id = seal.shuffle
          val retry = ctx.attemptNumber() > 0 || ctx.stageAttemptNumber() > 0
          val packets = if (retry) None else cached.get(reducer)
          archive = packets.isEmpty && seal.useArchive(remote.app, retry)
          // AQE can place multiple adjacent reducers of one generation in
          // this task. Keep exactly one decryptor, local to this stream.
          if (previous ne seal) {
            key = remote.key.cipher(seal.archive.fold(remote.app)(_.app), id)
            previous = seal
          }
          val source = packets match {
            case Some(_) => InputStream.nullInputStream()
            case None if archive => seal.archive.get.open(cursor, reducer)
            case None => CelebornIO.stream(client, seal, reducer, ctx, CelebornIO.noMetrics)
          }
          frames = new CelebornIO.Frames(source, Block, seal.totals(reducer), Some(key), reducer,
            Some(seal.winners), packets.map(_.iterator))
        }
      }
      true
    }

    override def read(): Int = {
      val b = new Array[Byte](1)
      if (read(b, 0, 1) < 0) -1 else b(0) & 255
    }
    override def read(bytes: Array[Byte], offset: Int, len: Int): Int = synchronized {
      java.util.Objects.checkFromIndexSize(offset, len, bytes.length)
      if (len == 0) return 0
      try {
        if (closed || !availableBlock()) return -1
        val n = math.min(len, block.remaining())
        block.get(bytes, offset, n)
        n
      } catch {
        case NonFatal(e) => onShuffleReadFailure(e); throw e
      }
    }
    override def close(): Unit = synchronized {
      if (!closed) {
        closed = true
        if (frames != null) {
          try {
            if (!ctx.isFailed() && !ctx.isInterrupted()) frames.verifyRemaining()
          } catch {
            case NonFatal(e) => onShuffleReadFailure(e)
          } finally frames.close()
        }
      }
    }
  }

  final class Batches(sc: SparkContext, remote: Endpoint, seals: Vector[Seal],
      schema: Array[Byte], specs: Array[ShufflePartitionSpec],
      @transient private val warm: Option[InlineArchive]) extends RDD[ColumnarBatch](sc, Nil) {
    private val hadoop = new SerializableConfiguration(sc.hadoopConfiguration)
    private val decode: SQLMetric = SQLMetrics.createNanoTimingMetric(sc, "native recovery decode")
    override def getPartitions: Array[Partition] =
      Array.tabulate(specs.length) { i =>
        val partition = RetainedPartition(i, specs(i))
        // Carry only this task's reducer packets, never the full exchange in
        // the RDD closure. Task retries always reopen the committed pack.
        warm.fold(partition) { pack =>
          require(seals.size == 1 && seals.head.archive.exists(_.app == remote.app))
          val slices = partition.slices(seals).map { case (_, r) => r -> pack.slice(r) }.toMap
          partition.copy(packets = slices)
        }
      }

    override def compute(split: Partition, ctx: TaskContext): Iterator[ColumnarBatch] = {
      val partition = split.asInstanceOf[RetainedPartition]
      val pieces = partition.slices(seals)
        .filter { case (seal, r) => seal.totals(r).bytes > 0 }
      val stream = new Blocks(remote, pieces, ctx, hadoop, partition.packets)
      val util = new NativeUtil()
      val decoder = try NativeBatchDecoderIterator(stream, decode, new Native(), util,
        tracingEnabled = false, expectedSchema = Some(schema))
      catch { case NonFatal(e) => util.close(); throw e }
      ctx.addTaskCompletionListener[Unit] { _ =>
        try decoder.close() finally try stream.close() finally util.close()
      }
      decoder
    }
  }
}
