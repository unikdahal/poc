package org.apache.spark.sql.lc

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.comet.shaded.arrow.memory.BufferAllocator
import org.apache.comet.shaded.arrow.vector._
import org.apache.comet.shaded.arrow.vector.complex.StructVector
import org.apache.comet.shaded.arrow.vector.ipc.ArrowReader
import org.apache.comet.shaded.arrow.vector.types.pojo.Schema
import org.apache.comet.vector.{CometDictionaryVector, CometVector}
import org.apache.spark.TaskContext
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch

private[lc] case class ReaderConfig(binding: Binding, input: StructType, output: StructType,
    args: Array[Int], keys: Array[Int], pass: Array[Int])

/** A single reader serves both Spark's columnar iterator and Comet's native C stream. */
private[lc] final class RunnerReader(
    alloc: BufferAllocator, cfg: ReaderConfig, source: Iterator[ColumnarBatch], task: TaskContext,
    metrics: Map[String, SQLMetric])
    extends ArrowReader(alloc) {
  private val summary = cfg.binding.spec.summary
  private val argumentSchema = CometBridge.schema(StructType(cfg.args.map(cfg.input(_))))
  private val outputSchema = CometBridge.schema(cfg.output)
  private var current = VectorSchemaRoot.create(outputSchema, alloc)
  override def getVectorSchemaRoot: VectorSchemaRoot = current
  private val inputs = alloc.newChildAllocator("lc-input", 0L, 64L << 20)
  private var remaining = Worker.maxResultBytes
  private var closed = false
  private var batch: ColumnarBatch = _
  private var pos = 0
  private var worker: Worker = _
  private var done = false
  private var emitted = false

  override protected def readSchema(): Schema = outputSchema
  override def bytesRead(): Long = Worker.maxResultBytes - remaining
  override protected def closeReadSource(): Unit = {
    if (closed) return
    closed = true
    try {
      if (worker != null) worker.close()
    } finally {
      try current.close() finally {
        try releaseBatch() finally inputs.close()
      }
    }
  }

  private def releaseBatch(): Unit = {
    // Comet hands out closeable Arrow references. Spark vectorized readers own and reuse theirs.
    if (batch != null && batch.numCols() > 0 && batch.column(0).isInstanceOf[CometVector])
      batch.close()
    batch = null
  }

  private def ready(): Boolean = {
    while (batch == null || pos >= batch.numRows()) {
      releaseBatch()
      if (!source.hasNext) return false
      batch = source.next()
      pos = 0
    }
    true
  }

  // Keep one owned key across batch boundaries. NaNs group together, as do signed zeros.
  private def key(row: Int): Seq[Any] = cfg.keys.iterator.map { i =>
    val col = batch.column(i)
    if (col.isNullAt(row)) null else cfg.input(i).dataType match {
      case BooleanType => col.getBoolean(row)
      case ByteType => col.getByte(row)
      case ShortType => col.getShort(row)
      case IntegerType | DateType => col.getInt(row)
      case LongType | TimestampType | TimestampNTZType => col.getLong(row)
      case FloatType => java.lang.Float.floatToIntBits(col.getFloat(row) + 0f)
      case DoubleType => java.lang.Double.doubleToLongBits(col.getDouble(row) + 0d)
      case StringType => col.getUTF8String(row).copy()
      case BinaryType => java.nio.ByteBuffer.wrap(col.getBinary(row).clone())
      case d: DecimalType => col.getDecimal(row, d.precision, d.scale).toJavaBigDecimal
      case t => throw new IllegalArgumentException(s"Invalid grouping type $t")
    }
  }.toVector

  private def chunk(group: Seq[Any]): Int = {
    val end = math.min(batch.numRows(), pos + 8192)
    if (cfg.keys.isEmpty) return end - pos
    var next = pos + 1
    while (next < end && key(next) == group) next += 1
    next - pos
  }

  // splitAndTransfer retains Arrow buffers. A native consumer may keep them after asking
  // for the next batch. Spark's reusable vectors and dictionaries take the column-copy path.
  private def project(indices: Array[Int], target: VectorSchemaRoot, n: Int, guest: Boolean = false): Unit = {
    if (indices.isEmpty) return
    val columns = indices.map(batch.column)
    val direct = columns.zipWithIndex.forall {
      case (_: CometDictionaryVector, _) => false
      case (c: CometVector, i) =>
        // A validity or boolean bitmap slice can expose bits outside a group. Nested
        // children and null slots may contain bytes outside the logical data as well.
        val safe = !guest || (n % 8 == 0 && !c.hasNull && Registry.supported(c.dataType()))
        safe && c.getValueVector.getField.getType == target.getVector(i).getField.getType
      case _ => false
    }
    if (direct) {
      columns.indices.foreach { i =>
        columns(i).asInstanceOf[CometVector].getValueVector.makeTransferPair(target.getVector(i))
          .splitAndTransfer(pos, n)
      }
      target.setRowCount(n)
    } else {
      CometBridge.copy(new ColumnarBatch(columns, batch.numRows()), pos, n, target)
      if (guest) target.getFieldVectors.asScala.foreach(clearNullSlots)
    }
  }

  // Spark can bulk-copy the physical contents of a nullable vector including unused
  // fixed-width slots. Clear them on the owned copy before crossing the trust boundary.
  private def clearNullSlots(vector: FieldVector): Unit = {
    vector match {
      case bits: BitVector if bits.getNullCount > 0 =>
        (0 until bits.getValueCount).foreach { i =>
          if (bits.isNull(i)) BitVectorHelper.unsetBit(bits.getDataBuffer, i)
        }
      case fixed: BaseFixedWidthVector if fixed.getNullCount > 0 =>
        val width = fixed.getTypeWidth.toLong
        (0 until fixed.getValueCount).foreach { i =>
          if (fixed.isNull(i)) fixed.getDataBuffer.setZero(i * width, width)
        }
      case _ => vector.getChildrenFromFields.asScala.foreach(clearNullSlots)
    }
  }

  private def send(n: Int): Unit = {
    val args = VectorSchemaRoot.create(argumentSchema, inputs)
    try {
      project(cfg.args, args, n, guest = true)
      metrics("inputBytes").add(worker.send(args))
      metrics("inputRows").add(n)
    } finally args.close()
    pos += n
  }

  override def loadNextBatch(): Boolean = {
    if (done) return false
    // Spark may close a returned struct, which removes its child vectors. Rebuild the
    // lightweight shells even when downstream retained the previous C stream buffers.
    current.close()
    current = VectorSchemaRoot.create(outputSchema, alloc)
    val root = current
    try {
      val hasInput = ready()
      val emptyGlobal = !hasInput && summary && cfg.keys.isEmpty && !emitted
      if (!hasInput && !emptyGlobal) {
        done = true
        if (worker != null) worker.finish()
        return false
      }
      if (worker == null) {
        metrics("workers").add(1L)
        worker = new Worker(cfg.binding, task)
        worker.start()
      }
      val group = key(pos)
      val n = if (summary) 1 else chunk(group)
      // This view borrows the reader's output vectors. The reader owns and clears them.
      val keep = new VectorSchemaRoot(root.getFieldVectors.subList(0, cfg.pass.length))
      project(cfg.pass, keep, n)
      if (summary) {
        worker.command('G')
        while (ready() && key(pos) == group) send(chunk(group))
        worker.command('E')
      } else send(n)
      val size = Replies.read(worker.input, n, root.getVector(cfg.pass.length).asInstanceOf[StructVector],
        alloc, remaining)
      remaining -= size
      metrics("outputBytes").add(size)
      metrics("outputRows").add(n)
      if (summary) metrics("groups").add(1L)
      root.setRowCount(n)
      emitted = true
      true
    } catch {
      case NonFatal(e) if worker != null =>
        try throw worker.failure(e) finally closeReadSource()
    }
  }
}
