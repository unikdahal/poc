package org.apache.spark.sql.lc

import java.io.DataInputStream

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

import org.apache.comet.shaded.arrow.memory.{ArrowBuf, BufferAllocator}
import org.apache.comet.shaded.arrow.vector._
import org.apache.comet.shaded.arrow.vector.complex.StructVector
import org.apache.comet.shaded.arrow.vector.ipc.message.ArrowFieldNode

/** Decode only buffer layouts selected by the trusted schema. No guest FlatBuffers, codecs,
  * object deserialization, buffer addresses, column counts or allocation hints enter the JVM.
  */
private[lc] object Replies {
  val MaxBytes = 16 * 1024 * 1024
  def read(in: DataInputStream, rows: Int, result: StructVector,
      allocator: BufferAllocator, remaining: Long = MaxBytes): Int = {
    require(in.readInt() == rows, s"Expected $rows output rows")
    val bitmap = (rows + 7) / 8
    val scratch = new Array[Byte](8192)
    val allowance = math.min(remaining, MaxBytes.toLong).toInt
    var budget = allowance
    val buffers = ArrayBuffer.empty[ArrowBuf]

    def receive(length: Int): ArrowBuf = {
      require(length >= 0 && length <= budget, "Output exceeds byte budget")
      budget -= length
      val buf = allocator.buffer(length)
      buffers += buf
      var pos = 0
      while (pos < length) {
        val count = math.min(scratch.length, length - pos)
        in.readFully(scratch, 0, count)
        buf.setBytes(pos, scratch, 0, count)
        pos += count
      }
      buf.writerIndex(length)
      buf
    }

    try {
      val parent = allocator.buffer(bitmap)
      buffers += parent
      parent.setOne(0L, bitmap.toLong)
      result.loadFieldBuffers(new ArrowFieldNode(rows, 0), List(parent).asJava)
      result.getChildrenFromFields.asScala.foreach { vector =>
        val valid = receive(bitmap)
        val nulls = BitVectorHelper.getNullCount(valid, rows)
        require(vector.getField.isNullable || nulls == 0, s"Unexpected null in ${vector.getName}")
        val fields = vector match {
          case _: BitVector => List(valid, receive(bitmap))
          case fixed: BaseFixedWidthVector =>
            List(valid, receive(Math.multiplyExact(rows, fixed.getTypeWidth)))
          case _: BaseVariableWidthVector =>
            val offsets = receive(Math.multiplyExact(rows + 1, 4))
            require(offsets.getInt(0) == 0, "Nonzero first offset")
            var last = 0
            var i = 1
            while (i <= rows) {
              val next = offsets.getInt(i * 4L)
              require(next >= last && next <= budget, "Invalid variable-width offset")
              last = next
              i += 1
            }
            val values = receive(last)
            // Arrow permits nonempty spans under nulls. Java skips these spans during
            // UTF-8 validation. Scrub their bytes before handing buffers to native code.
            if (nulls != 0) {
              var row = 0
              while (row < rows) {
                if (BitVectorHelper.get(valid, row) == 0) {
                  val begin = offsets.getInt(row * 4L)
                  val end = offsets.getInt((row + 1) * 4L)
                  values.setZero(begin.toLong, (end - begin).toLong)
                }
                row += 1
              }
            }
            List(valid, offsets, values)
          case _ => throw new IllegalArgumentException("Unsupported response vector")
        }
        vector.loadFieldBuffers(new ArrowFieldNode(rows, nulls), fields.asJava)
        vector.validateFull()
        vector match {
          case d: DecimalVector =>
            (0 until rows).foreach(i => require(d.isNull(i) || d.getObject(i).precision <= d.getPrecision,
              "Decimal exceeds declared precision"))
          case _ =>
        }
      }
      result.setValueCount(rows)
      allowance - budget
    } finally buffers.reverseIterator.foreach(_.close())
  }
}
