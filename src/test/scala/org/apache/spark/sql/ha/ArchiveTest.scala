package org.apache.spark.sql.ha

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, EOFException, ObjectOutputStream}
import java.nio.file.Files
import java.security.SecureRandom
import javax.crypto.AEADBadTagException

import org.junit.Assert._
import org.junit.Test

class ArchiveTest {
  @Test def framesAreBoundToAppShuffleReducerAndKey(): Unit = {
    val file = Files.createTempFile("ha-test-", ".key")
    val secret = new Array[Byte](32)
    new SecureRandom().nextBytes(secret)
    Files.write(file, secret)
    try {
      val key = KeyRef.admit(file.toString)
      val writer = key.cipher("app", 12)
      val bytes = Array.tabulate[Byte](100000)(i => i.toByte)
      java.nio.ByteBuffer.wrap(bytes).putInt(bytes.length)
      val wire = writer.encode(bytes, 2, 17L, 0)
      def decode(cipher: FrameCipher, reducer: Int): Array[Byte] = {
        val in = new DataInputStream(new ByteArrayInputStream(wire))
        cipher.decode(in, in.read(), reducer)
      }
      assertArrayEquals(bytes, decode(key.cipher("app", 12), 2))
      assertThrows(classOf[AEADBadTagException], () => decode(key.cipher("app", 13), 2))
      assertThrows(classOf[AEADBadTagException], () => decode(key.cipher("other", 12), 2))
      assertThrows(classOf[AEADBadTagException], () => decode(key.cipher("app", 12), 3))
      wire(22) = (wire(22) ^ 1).toByte
      assertThrows(classOf[AEADBadTagException], () => decode(key.cipher("app", 12), 2))

      val encoded = new ByteArrayOutputStream()
      val out = new ObjectOutputStream(encoded)
      out.writeObject(key)
      out.close()
      assertFalse(encoded.toByteArray.toSeq.containsSlice(secret.toSeq))
      Files.write(file, new Array[Byte](32))
      assertThrows(classOf[IllegalArgumentException], () => key.copy().cipher("app", 12))
    } finally Files.delete(file)
  }

  @Test def validatePackingAndTruncation(): Unit = {
    val totals = Array(Proof(10, 1), Proof(), Proof(20, 1))
    assertEquals(Vector((0, 1), (1, 3)), Archive.grouping(totals, 10))
    val packs = Array(Pack(0, "a", Array(0, 5)), Pack(1, "b", Array(0, 0, 9)))
    val checkpoint = Archive("app", packs)
    checkpoint.validate(totals)
    assertThrows(classOf[IllegalArgumentException], () =>
      checkpoint.copy(packs = packs.drop(1)).validate(totals))
    assertThrows(classOf[IllegalArgumentException], () =>
      checkpoint.copy(packs = Array(Pack(0, "a", Array(0, 5, 5, 4)))).validate(totals))
    val bytes = Array[Byte](1, 2, 3, 4)
    val stream = new Archive.Slice(new ByteArrayInputStream(bytes), 2)
    assertArrayEquals(bytes.take(2), stream.readAllBytes())
    assertEquals(-1, stream.read())
    assertThrows(classOf[EOFException], () =>
      new Archive.Slice(new ByteArrayInputStream(bytes), 6).readAllBytes())
  }
}
