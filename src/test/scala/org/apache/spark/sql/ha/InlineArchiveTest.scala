package org.apache.spark.sql.ha

import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.Files
import javax.crypto.AEADBadTagException

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.junit.Assert._
import org.junit.Test

class InlineArchiveTest {
  @Test def capsAreIndependentOfShuffleSize(): Unit = {
    val max = InlineArchive.Max
    def allowance(maps: Int = 8, reducers: Int = 8, ranges: Int = 1, limit: Long = max,
        result: Long = 1024L * max): Int =
      InlineArchive.perMap(limit, result, maps, reducers, ranges)
    assertEquals(max / 8, allowance())
    assertEquals(max / 8, allowance(result = 0))
    assertEquals(0, allowance(result = max))
    assertEquals(0, allowance(limit = 0))
    assertEquals(0, allowance(maps = 65))
    assertEquals(0, allowance(reducers = 129))
    assertEquals(0, allowance(ranges = 2))
    assertThrows(classOf[IllegalArgumentException], () => allowance(limit = max + 1))
    val capture = new MapCapture(4)
    val direct = ByteBuffer.allocateDirect(8).putLong(42L)
    direct.flip()
    direct.position(4)
    capture.add(0, direct)
    assertEquals(4, direct.position())
    assertEquals(42, ByteBuffer.wrap(capture.result.get.head.packet).getInt())
    capture.add(0, direct)
    assertTrue(capture.result.isEmpty)
    val receipts = new Receipts(2, 1, 4)
    receipts.accept(0, Receipt(0, 5, Array(Proof()), Some(Array.empty)))
    receipts.accept(1, Receipt(1, 6, Array(Proof()), capture.result))
    receipts.verify(Array(5, 6))
    assertTrue(receipts.inline.isEmpty)
  }

  @Test def directCiphertextUsesTheReceiptArrayAndSpillsOnce(): Unit = {
    val c = new MapCapture(5)
    val sent = scala.collection.mutable.ArrayBuffer.empty[CapturedBlock]
    def spill(block: CapturedBlock): Unit = { sent += block }
    val slot = c.reserve(7, 5)(spill).get
    slot.putInt(42).put(1.toByte)
    assertSame(slot.array(), c.result.get.head.packet)
    assertTrue(c.reserve(8, 1)(spill).isEmpty)
    assertTrue(c.reserve(8, 1)(spill).isEmpty)
    assertTrue(c.result.isEmpty)
    assertEquals(1, sent.size)
    assertEquals(7, sent.head.reducer)
    assertSame(slot.array(), sent.head.packet)
    assertArrayEquals(Array[Byte](0, 0, 0, 42, 1), sent.head.packet)
    val many = new MapCapture(512)
    (1 to 256).foreach(_ => assertTrue(many.reserve(0, 1)(spill).isDefined))
    assertTrue(many.reserve(0, 1)(spill).isEmpty)
    assertEquals(257, sent.size)
  }

  @Test def overflowHandsOffTheEntirePrefixExactlyOnce(): Unit = {
    val c = new MapCapture(8)
    val flushed = scala.collection.mutable.ArrayBuffer.empty[(Int, Int)]
    def send(b: CapturedBlock): Unit = {
      flushed += ((b.reducer, ByteBuffer.wrap(b.packet).getInt()))
    }
    def packet(n: Int) = ByteBuffer.allocate(4).putInt(0, n)
    assertTrue(c.offer(2, packet(10))(send))
    assertTrue(c.offer(1, packet(20))(send))
    assertTrue(flushed.isEmpty)
    assertFalse(c.offer(2, packet(30))(send))
    assertFalse(c.offer(3, packet(40))(send))
    assertEquals(Vector(2 -> 10, 1 -> 20), flushed.toVector)
    assertTrue(c.result.isEmpty)
  }

  @Test def onlyCompleteAuthenticatedWinnerBytesReachThePack(): Unit = {
    val root = Files.createTempDirectory("ha-inline")
    val conf = new Configuration()
    val secret = root.resolve("key")
    Files.write(secret, new Array[Byte](32))
    val ep = Endpoint("producer", "", 0, "", "", KeyRef.admit(secret.toString))
    val crypto = ep.key.cipher(ep.app, 2)
    val accepted = new Receipts(2, 2, 512)
    try {
      // Task result delivery order need not be map order.
      for (i <- Seq(1, 0)) {
        val block = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN)
        block.putLong(16).putLong(1).putLong(i.toLong)
        block.flip()
        val packet = ByteBuffer.allocateDirect(128)
        val proof = crypto.encodeBlock(block, i, 1, 40L + i, 0, packet)
        val copy = new MapCapture(512)
        copy.add(1, packet)
        packet.put(0, 99.toByte)
        accepted.accept(i, Receipt(i, 40 + i, Array(Proof(), proof), copy.result))
      }
      accepted.verify(Array(40, 41))
      val seal = Seal(2, 0, accepted.attempts, accepted.totals, Array(Array.empty[String], Array("live")))
      val inline = accepted.inline.get
      assertTrue(inline.slice(0).isEmpty)
      assertArrayEquals(inline.open(1).readAllBytes(), InlineArchive.open(inline.slice(1).iterator).readAllBytes())
      def write(s: Seal, open: Int => java.io.InputStream) =
        Archive.writePack(conf, ep, root.toString, s, NativeFrames.Block, 0, 2)(open)
      val pack = write(seal, inline.open)
      val direct = Archive.writeInlinePack(conf, ep, root.toString, seal, inline)
      assertArrayEquals(pack.offsets, direct.offsets)
      assertEquals(pack.sha256.toList, direct.sha256.toList)
      val packets = inline.slice(1)
      def verify(values: Array[Array[Byte]], winners: Array[Int] = seal.winners): Unit = {
        val reader = new CelebornIO.Frames(java.io.InputStream.nullInputStream(), NativeFrames.Block,
          seal.totals(1), Some(ep.key.cipher(ep.app, 2)), 1, Some(winners), Some(values.iterator))
        try reader.verifyRemaining() finally reader.close()
      }
      verify(packets)
      assertThrows(classOf[IllegalArgumentException], () => verify(packets.drop(1)))
      assertThrows(classOf[IllegalArgumentException], () => verify(packets, Array(41, 40)))
      assertThrows(classOf[IllegalArgumentException], () => verify(packets ++ packets))
      assertThrows(classOf[IllegalArgumentException], () =>
        verify(packets.updated(0, packets.head.dropRight(1))))
      assertThrows(classOf[IllegalArgumentException], () =>
        verify(packets.updated(0, packets.head ++ Array[Byte](0))))
      val damaged = packets.head.clone()
      damaged(38) = (damaged(38) ^ 1).toByte
      assertThrows(classOf[AEADBadTagException], () => verify(packets.updated(0, damaged)))
      assertThrows(classOf[IllegalArgumentException], () =>
        Archive.writeInlinePack(conf, ep, root.toString, seal.copy(totals = Array(Proof(), Proof())), inline))
      val archive = Archive(ep.app, Array(pack))
      archive.validate(seal.totals)
      val frames = new CelebornIO.Frames(archive.open(conf, 1), NativeFrames.Block, seal.totals(1),
        Some(ep.key.cipher(ep.app, 2)), 1, Some(seal.winners))
      assertEquals(1L, frames.nextBlock().getLong(16))
      assertEquals(0L, frames.nextBlock().getLong(16))
      assertFalse(frames.hasNext)
      assertThrows(classOf[IllegalArgumentException], () =>
        write(seal.copy(winners = Array(40, 42)), inline.open))
      val bytes = inline.open(1).readAllBytes()
      bytes(38) = (bytes(38) ^ 1).toByte
      assertThrows(classOf[AEADBadTagException], () =>
        write(seal, _ => new java.io.ByteArrayInputStream(bytes)))
    } finally new Path(root.toUri).getFileSystem(conf).delete(new Path(root.toUri), true)
  }
}
