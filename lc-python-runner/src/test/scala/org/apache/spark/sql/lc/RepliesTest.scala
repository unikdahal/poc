package org.apache.spark.sql.lc

import java.io.{ByteArrayInputStream, DataInputStream}
import java.nio.{ByteBuffer, ByteOrder}

import org.apache.comet.shaded.arrow.memory.RootAllocator
import org.apache.comet.shaded.arrow.vector.VectorSchemaRoot
import org.apache.comet.shaded.arrow.vector.complex.StructVector
import org.apache.spark.sql.types._
import org.junit.Assert._
import org.junit.Test

class RepliesTest {
  private def reject(bytes: Array[Byte], message: String, nullable: Boolean = true,
      remaining: Long = Replies.MaxBytes): Unit = {
    val allocator = new RootAllocator(1024 * 1024)
    val schema = new StructType().add("result", new StructType().add("value", StringType, nullable))
    val root = VectorSchemaRoot.create(CometBridge.schema(schema), allocator)
    try {
      val error = assertThrows(classOf[Exception], () => {
        Replies.read(new DataInputStream(new ByteArrayInputStream(bytes)), 1,
          root.getVector(0).asInstanceOf[StructVector], allocator, remaining)
        ()
      })
      assertTrue(error.toString, error.toString.contains(message))
    } finally {
      root.close()
      assertEquals(0L, allocator.getAllocatedMemory)
      allocator.close()
    }
  }

  private def frame(first: Int, last: Int): Array[Byte] = ByteBuffer.allocate(13)
    .putInt(1).put(1.toByte).order(ByteOrder.LITTLE_ENDIAN).putInt(first).putInt(last).array()

  @Test def cardinality(): Unit = reject(Array[Byte](127, -1, -1, -1), "output rows")
  @Test def offsets(): Unit = {
    reject(frame(4, 4), "first offset")
    reject(frame(0, -1), "variable-width offset")
    reject(frame(0, Int.MaxValue), "variable-width offset")
  }
  @Test def cumulativeBudget(): Unit = {
    reject(frame(0, 0), "byte budget", remaining = 0)
    reject(frame(0, 1) :+ 65.toByte, "variable-width offset", remaining = 9)
  }
  @Test def truncated(): Unit = reject(frame(0, 15), "EOFException")
  @Test def invalidText(): Unit = reject(frame(0, 1) :+ 0xff.toByte, "UTF-8")
  @Test def forbiddenNull(): Unit =
    reject(Array[Byte](0, 0, 0, 1, 0), "Unexpected null", nullable = false)

  @Test def nullStringStorage(): Unit = {
    val allocator = new RootAllocator(1024 * 1024)
    val schema = new StructType().add("result", new StructType().add("value", StringType))
    val root = VectorSchemaRoot.create(CometBridge.schema(schema), allocator)
    try {
      val bytes = frame(0, 1) :+ 0xff.toByte
      bytes(4) = 0
      val result = root.getVector(0).asInstanceOf[StructVector]
      Replies.read(new DataInputStream(new ByteArrayInputStream(bytes)), 1, result, allocator)
      val field = result.getChildrenFromFields.get(0)
      assertTrue(field.isNull(0))
      assertEquals(0, field.getDataBuffer.getByte(0).toInt)
    } finally {
      root.close()
      assertEquals(0L, allocator.getAllocatedMemory)
      allocator.close()
    }
  }
}
