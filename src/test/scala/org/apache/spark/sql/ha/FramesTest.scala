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

  @Test def rejectLosingAttemptAndSequenceMismatch(): Unit = {
    val secret = new javax.crypto.spec.SecretKeySpec(new Array[Byte](32), "AES")
    val (payload, target) = frame(0, 41L)
    def verify(attempt: Int, sequence: Int): Unit = {
      val packet = new FrameCipher(secret).encode(payload, 0, attempt, sequence)
      new CelebornIO.Frames(new ByteArrayInputStream(packet), 1, target,
        Some(new FrameCipher(secret)), 0, Some(Array(7))).verifyRemaining()
    }
    verify(7, 0)
    assertThrows(classOf[IllegalArgumentException], () => verify(6, 0))
    assertThrows(classOf[IllegalArgumentException], () => verify(7, 1))
  }

  @Test def wideRowsSurviveTheOldFrameBoundary(): Unit = {
    val size = 17 * 1024 * 1024
    val b = ByteBuffer.allocate(16 + 4 + size + 32)
    b.putInt(b.capacity()).putInt(0).putInt(0).putInt(1).putInt(size)
    b.order(ByteOrder.nativeOrder()).putLong(0).putLong(42)
    val proof = CelebornIO.sign(b.array())
    assertEquals(List(42L), read(b.array(), proof))
  }

  @Test def authenticateOpaqueNativeBlocksBeforeDecode(): Unit = {
    val block = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN)
      .putLong(16).putLong(1).putLong(42).array()
    val bytes = ByteBuffer.allocate(16 + 4 + block.length + 32)
    bytes.putInt(bytes.capacity()).putInt(3).putInt(7).putInt(1).putInt(block.length).put(block)
    val proof = CelebornIO.sign(bytes.array())
    def reader() = new CelebornIO.Frames(new ByteArrayInputStream(bytes.array()),
      NativeFrames.Block, proof)
    val frames = reader()
    assertEquals(42L, frames.nextBlock().getLong(16))
    assertFalse(frames.hasNext)
    reader().verifyRemaining()
    bytes.put(24, 17.toByte)
    assertThrows(classOf[IllegalArgumentException], () => reader().nextBlock())
  }

  @Test def keepRetentionAuthorityOffExecutors(): Unit = {
    Seq("spark.executorEnv.", "spark.kubernetes.executor.secretKeyRef.").foreach { prefix =>
      val conf = new org.apache.spark.SparkConf(false).setMaster("local[1]")
        .set(prefix + "CELEBORN_RETAINED_KEY_FILE", "/authority/key")
      assertThrows(classOf[IllegalArgumentException], () => Batch.shuffleSettings(conf))
    }
  }

  @Test def onlyCelebornCanBackProtectedExchanges(): Unit = {
    RecoveryPolicy(Map.empty)
    RecoveryPolicy(Map("shuffleStorage" -> "celeborn"))
    Seq("hybrid", "archive", "direct", "inline").foreach { mode =>
      assertThrows(classOf[IllegalArgumentException], () => RecoveryPolicy(Map("shuffleStorage" -> mode)))
    }
    val empty = Seal(3, 0, Array(0), Array(Proof()), Array(Array.empty[String]), "producer")
    empty.validate(1)
    assertThrows(classOf[IllegalArgumentException], () => empty.copy(producer = "").validate(1))
    assertThrows(classOf[IllegalArgumentException], () => empty.copy(locations = Array.empty).validate(1))
  }

  @Test def validateManifestAndEmptyPartitions(): Unit = {
    val real = frame(2, 4)._2
    val seal = Seal(1, 2, Array(0, 2), Array(real, Proof()), Array(Array("where"), Array()), "producer")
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
