package org.apache.spark.sql.ha

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, EOFException, ObjectOutputStream}
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.Files
import java.util.Base64

import org.apache.celeborn.common.protocol.RetainedApplication
import org.junit.Assert._
import org.junit.Test

class RetainedShuffleTest {
  private def withKey(f: KeyRef => Unit): Unit = {
    val path = Files.createTempFile("retained-key", ".bin")
    try f(KeyRef.admit(Files.write(path, Array.tabulate[Byte](32)(_.toByte)).toString))
    finally Files.delete(path)
  }

  @Test def onlySizePinnedIcebergScansWithCompleteStatistics(): Unit = {
    val summary = new java.util.HashMap[String, String]()
    def estimate = RetainedFanout.summaryBytes(summary)
    assertEquals(None, estimate)
    summary.put("total-files-size", "1048576")
    summary.put("total-records", "500")
    assertEquals(None, estimate)
    summary.put("total-delete-files", "0")
    assertEquals(Some(1048576L), estimate)
    Seq("1", "-1", "unknown").foreach { v =>
      summary.put("total-delete-files", v)
      assertEquals(None, estimate)
    }
    summary.put("total-delete-files", "0")
    Seq("0", "-99", "18446744073709551615").foreach { v =>
      summary.put("total-files-size", v)
      assertEquals(None, estimate)
    }
  }

  @Test def scopedCredentials(): Unit = withKey { key =>
    val run = "ha" + "1" * 32
    val first = RetainedApplication.name(run, 1)
    val next = RetainedApplication.name(run, 2)
    val raw = Array.tabulate[Byte](32)(i => (50 + i).toByte)
    val password = Base64.getEncoder.encodeToString(raw)
    val wrapped = key.wrap(next, password)
    assertEquals(password, key.unwrap(next, wrapped))
    assertThrows(classOf[java.security.InvalidKeyException], () => key.unwrap(first, wrapped))
    val ep = Endpoint(next, "localhost", 9097, "t", "u", key, wrapped)
    assertFalse(ep.toString.contains(wrapped))
    val bytes = new ByteArrayOutputStream()
    RunStore.use(new ObjectOutputStream(bytes))(_.writeObject(ep))
    assertFalse(bytes.toByteArray.toSeq.containsSlice(raw.toSeq))
    assertFalse(bytes.toString("ISO-8859-1").contains(password))
    val conf = new org.apache.spark.SparkConf(false).setMaster("local[2]")
      .set("spark.celeborn.auth.enabled", "true")
    val owner = new DriverShuffle(run, 2, conf, key)
    try {
      assertTrue(owner.admits(first))
      assertTrue(owner.admits(next))
      assertFalse(owner.admits(RetainedApplication.name(run, 3)))
      assertFalse(owner.admits(RetainedApplication.name("ha" + "2" * 32, 1)))
      assertFalse(owner.admits(run))
    } finally owner.close()
  }

  @Test def readOnlyCompleteAuthenticatedWinners(): Unit = withKey { key =>
    val accepted = new Receipts(2, 2)
    val crypto = key.cipher("producer", 2)
    val packets = Seq(1, 0).map { i =>
      val block = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN)
      block.putLong(16).putLong(1).putLong(i.toLong).flip()
      val wire = ByteBuffer.allocateDirect(128)
      val proof = crypto.encodeBlock(block, i, 1, 40L + i, 0, wire)
      accepted.accept(i, Receipt(i, 40 + i, Array(Proof(), proof)))
      val bytes = new Array[Byte](wire.remaining())
      wire.get(bytes)
      bytes
    }
    accepted.verify(Array(40, 41))
    val bytes = packets.head ++ packets.last
    def verify(data: Array[Byte], winners: Array[Int] = accepted.attempts,
        app: String = "producer"): Unit = {
      val stream = new CelebornIO.Frames(new ByteArrayInputStream(data), NativeFrames.Block,
        accepted.totals(1), Some(key.cipher(app, 2)), 1, Some(winners))
      try stream.verifyRemaining() finally stream.close()
    }
    verify(bytes)
    verify(packets.last ++ packets.head)
    assertThrows(classOf[IllegalArgumentException], () => verify(bytes, Array(40, 42)))
    assertThrows(classOf[IllegalArgumentException], () => verify(packets.head ++ packets.head))
    assertThrows(classOf[IllegalArgumentException], () => verify(packets.head))
    assertThrows(classOf[EOFException], () => verify(bytes.dropRight(1)))
    assertThrows(classOf[javax.crypto.AEADBadTagException], () => verify(bytes, app = "replacement"))
    bytes(30) = (bytes(30) ^ 1).toByte
    assertThrows(classOf[javax.crypto.AEADBadTagException], () => verify(bytes))
  }
}
