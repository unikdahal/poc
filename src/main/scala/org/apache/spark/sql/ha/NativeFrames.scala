package org.apache.spark.sql.ha

import java.io.{IOException, InputStream}
import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal

import org.apache.comet.{CometShuffleBlockIterator, CometShuffleReadFailureHandler, Native}
import org.apache.comet.shuffle.{CelebornMapOutputPusher, NativeShuffleFrames}
import org.apache.comet.vector.NativeUtil
import org.apache.spark.{Partition, SparkContext, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.comet.execution.shuffle.{NativeBatchDecoderIterator, RecoveryReducer, RecoveryWriter}
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, ShufflePartitionSpec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch

private[ha] object NativeFrames {
  // Distinguishes an opaque IPC block from an UnsafeRow frame.
  val Block = -1
  private val Overhead = 16 + 4 + 32

  def write(writer: RecoveryWriter, planId: Int, remote: Endpoint, id: Int, first: Int, maps: Int,
      reducers: Int, ctx: TaskContext, input: Iterator[Product2[Int, ColumnarBatch]],
      route: Option[TaskRoute]): Receipt = {
    def acquire(): Endpoint.TaskBinding = {
      val binding = remote.task(ctx)
      route.foreach(_.install(remote, id, maps, binding.client))
      binding
    }
    def run(ready: () => Endpoint.TaskBinding): Receipt = {
      val pusher = new Pusher(remote, id, first, maps, reducers, ctx, ready)
      try {
        writer.write(ctx, input, planId, pusher)
        pusher.receipt
      } finally pusher.abort()
    }
    if (reducers == 1 && Endpoint.cold(remote)) {
      RangePipeline.prepare[Endpoint.TaskBinding, Receipt] {
        val binding = acquire()
        binding.client.asInstanceOf[org.apache.celeborn.client.ShuffleClientImpl]
          .warmRetainedPush(id, maps)
        binding
      }(run)
    } else {
      val binding = acquire()
      run(() => binding)
    }
  }

  /** Comet invokes this callback from native worker threads. Never consult Spark's
    * task thread-local state here. A complete block is signed, encrypted and handed
    * to the client before releasing the borrowed native frame. */
  private final class Pusher(remote: Endpoint, id: Int, first: Int, maps: Int,
      reducers: Int, ctx: TaskContext, ready: () => Endpoint.TaskBinding)
      extends CelebornMapOutputPusher {
    private val loader = Thread.currentThread().getContextClassLoader
    // Only the Spark thread or the registration pool creates a client.
    // Native callbacks may join that work but cannot create a second client.
    private var acquired = false
    private lazy val binding = {
      val current = ready()
      acquired = true
      current
    }
    private def client = binding.client
    private lazy val crypto = binding.cipher(remote.app, id)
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
      val bytes = io.netty.buffer.PooledByteBufAllocator.DEFAULT.directBuffer(capacity, capacity)
      var handedOff = false
      try {
        val packet = bytes.nioBuffer(0, capacity)
        encode(packet)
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
      remote.finish(client, id, map, attempt, maps, reducers, sequence == 0)
      committed = true
      sizes
    }
    override def abort(): Unit = synchronized {
      if (closed.compareAndSet(false, true) && acquired) client.cleanup(id, map, attempt)
    }
    def receipt: Receipt = synchronized {
      require(committed)
      Receipt(map, attempt, totals)
    }
  }

  /** At most one reducer stream and one decrypted IPC block are live per reader.
    * A short-circuit consumer still verifies the opened reducer at task completion. */
  private final class Blocks(remote: Endpoint, pieces: Iterator[(Seal, Int)], ctx: TaskContext)
      extends InputStream with CometShuffleReadFailureHandler {
    private lazy val binding = remote.task(ctx)
    private var frames: CelebornIO.Frames = _
    private var block = ByteBuffer.allocate(0)
    private var id = 0
    private var previous: Seal = _
    private var key: FrameCipher = _
    private var closed = false

    override def onShuffleReadFailure(cause: Throwable): Unit = {
      throw new IOException(s"HA_LIVE_READ_FAILED[$id]", cause)
    }

    private def availableBlock(): Boolean = {
      while (!block.hasRemaining) {
        if (frames != null && frames.hasNext) block = frames.nextBlock()
        else {
          frames = null
          if (!pieces.hasNext) return false
          val (seal, reducer) = pieces.next()
          id = seal.shuffle
          if (previous ne seal) {
            key = binding.cipher(seal.producer, id)
            previous = seal
          }
          val source = RecoveryMetrics.timed("reader_open") {
            CelebornIO.stream(remote, binding.client, seal, reducer, ctx, CelebornIO.noMetrics)
          }
          frames = new CelebornIO.Frames(source, Block, seal.totals(reducer), Some(key), reducer,
            Some(seal.winners))
        }
      }
      true
    }

    /** Each authenticated frame contains exactly one block. Supply its body
      * to ShuffleScan in one copy without reparsing it via readFully and an
      * intermediate thread-local byte array. The buffer can be reused only
      * after native code requests the next block. */
    def direct(fields: Int): CometShuffleBlockIterator = new CometShuffleBlockIterator(this) {
      private var data = super.getBuffer()
      private var length = 0
      override def getBuffer(): ByteBuffer = data
      override def getCurrentBlockLength(): Int = length
      override def hasNext(): Int = Blocks.this.synchronized {
        try {
          if (Blocks.this.closed || !availableBlock()) {
            close()
            -1
          } else {
            // Frames.nextBlock has already checked the little-endian length.
            require(block.getLong(8) == fields.toLong, "Unexpected IPC column count")
            block.position(16)
            length = block.remaining()
            if (length > data.capacity()) data = ByteBuffer.allocateDirect(length)
            data.clear()
            data.put(block)
            data.flip()
            length
          }
        } catch {
          case NonFatal(e) => onShuffleReadFailure(e); throw e
        }
      }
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
      reducer: Option[RecoveryReducer] = None) extends RDD[ColumnarBatch](sc, Nil) {
    def aggregate(op: RecoveryReducer): Batches =
      new Batches(sparkContext, remote, seals, schema, specs, Some(op))

    private val partitionCount = specs.length
    private val decode: SQLMetric = SQLMetrics.createNanoTimingMetric(sc, "native recovery decode")
    override def getPartitions: Array[Partition] =
      Array.tabulate(specs.length)(i => RetainedPartition(i, specs(i)))

    override def compute(split: Partition, ctx: TaskContext): Iterator[ColumnarBatch] = {
      val partition = split.asInstanceOf[RetainedPartition]
      val pieces = partition.slices(seals)
        .filter { case (seal, r) => seal.totals(r).bytes > 0 }
      val stream = new Blocks(remote, pieces, ctx)
      reducer match {
        case Some(op) => return op.read(stream.direct(op.inputFields), ctx, partitionCount, split.index)
        case None =>
      }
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
