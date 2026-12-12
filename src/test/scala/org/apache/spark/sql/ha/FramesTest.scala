package org.apache.spark.sql.ha

import java.io.{ByteArrayInputStream, EOFException}
import java.nio.{ByteBuffer, ByteOrder}
import org.junit.Assert._
import org.junit.Test

class FramesTest {
  private def frame(map: Int, value: Long): (Array[Byte], Proof) = {
    val b = ByteBuffer.allocate(16 + 4 + 16 + 32)
    b.putInt(b.capacity()).putInt(map).putInt(0).putInt(1).putInt(16)
    b.order(ByteOrder.nativeOrder()).putLong(0).putLong(value)
    (b.array(), CelebornIO.sign(b.array()))
  }
  private def read(bytes: Array[Byte], target: Proof) =
    new CelebornIO.Frames(new ByteArrayInputStream(bytes), 1, target).map(_.getLong(0)).toList

  @Test def validateBeforeRowAccessAndAtEof(): Unit = {
    val (a, first) = frame(0, 27)
    val (b, second) = frame(1, 33)
    val target = first + second
    assertEquals(List(33L, 27L), read(b ++ a, target))
    assertThrows(classOf[IllegalArgumentException], () => read(a ++ a, target))
    assertThrows(classOf[IllegalArgumentException], () => read(a, target))
    assertThrows(classOf[EOFException], () => read(a.dropRight(1), first))
    a(28) = 0
    val rows = new CelebornIO.Frames(new ByteArrayInputStream(a), 1, first)
    assertThrows(classOf[IllegalArgumentException], () => rows.next())
  }

  @Test def validateManifestAndEmptyPartitions(): Unit = {
    val real = frame(2, 4)._2
    val seal = Seal(1, 2, Array(0, 2), Array(real, Proof()), Array(Array("where"), Array()))
    val restored = Codec.decode(Codec.encode(seal), classOf[Seal])
    restored.validate(2)
    assertEquals(real, restored.totals.head)
    assertEquals(4, restored.end)
    assertThrows(classOf[IllegalArgumentException], () =>
      restored.copy(locations = Array(Array(), Array())).validate(2))
    assertThrows(classOf[IllegalArgumentException], () =>
      restored.copy(winners = Array(-1, 2)).validate(2))
    assertTrue(read(Array.empty, Proof()).isEmpty)
    val layout = Layout(7, 3, 2, "hash")
    assertEquals(List(3, 3, 1), layout.starts.map(layout.count).toList)
  }
}
