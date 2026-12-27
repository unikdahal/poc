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

  @Test def pageEncryptionIgnoresUnusedCapacityAndIsWireCompatible(): Unit = {
    val secret = new javax.crypto.spec.SecretKeySpec(new Array[Byte](32), "AES")
    val plain = java.nio.ByteBuffer.allocate(12).putInt(12).putLong(1234L).array()
    val buffer = plain ++ Array.fill[Byte](500)(42)
    val expected = new FrameCipher(secret).encode(plain, 0, 0L, 3, encodedBlock = true)
    val wire = new FrameCipher(secret).encodePage(buffer, plain.length, 3)
    java.util.Arrays.fill(buffer, 0.toByte)
    assertArrayEquals(expected, wire)
    val in = new DataInputStream(new ByteArrayInputStream(wire))
    val result = new VerifiedPage(new FrameCipher(secret).decode(in, in.readUnsignedByte(), 0))
    assertEquals(8, result.length)
    assertArrayEquals(plain.drop(4), result.stream.readAllBytes())
    assertArrayEquals(result.stream.readAllBytes(), result.copyIpc())
    assertThrows(classOf[IllegalArgumentException], () =>
      new FrameCipher(secret).encodePage(buffer, plain.length, 4))
  }

  @Test def localPacksPreserveHadoopChecksumsPermissionsAndExclusiveCreation(): Unit = {
    import java.nio.file.attribute.PosixFilePermissions
    import org.apache.hadoop.fs.{LocalFileSystem, Path, RawLocalFileSystem}
    val root = Files.createTempDirectory("ha-posix-")
    val conf = new org.apache.hadoop.conf.Configuration(false)
    conf.set("fs.permissions.umask-mode", "077")
    conf.setBoolean("fs.file.impl.disable.cache", true)
    val file = root.resolve("run/pack")
    val path = new Path(file.toUri)
    val bytes = Array.tabulate[Byte](4000)(_.toByte)
    try {
      val obj = Storage.writeObject(conf, path)(_.write(bytes))
      val crc = file.resolveSibling(".pack.crc")
      assertTrue(Files.size(crc) > 8)
      assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(file.getParent)))
      Seq(file, crc).foreach(p => assertEquals("rw-------",
        PosixFilePermissions.toString(Files.getPosixFilePermissions(p))))
      assertThrows(classOf[java.io.IOException], () => Storage.writeObject(conf, path)(_.write(0)))
      assertArrayEquals(bytes, RunStore.use(Storage.openObject(conf, obj))(_.readAllBytes()))
      val custom = new LocalFileSystem(new RawLocalFileSystem() {})
      assertSame(custom, LocalCheckpoint.withWriter(custom)(identity))
      val wrapper = new LocalFileSystem() {}
      assertSame(wrapper, LocalCheckpoint.withWriter(wrapper)(identity))
    } finally org.apache.spark.util.Utils.deleteRecursively(root.toFile)
  }

  @Test def localInventoryMatchesLocatedListingAndRejectsLinks(): Unit = {
    val conf = new org.apache.hadoop.conf.Configuration()
    val root = Files.createTempDirectory("ha-inventory-")
    val path = new org.apache.hadoop.fs.Path(root.toUri)
    val fs = path.getFileSystem(conf)
    def original(): String = {
      val files = fs.listFiles(path, true)
      val sha = java.security.MessageDigest.getInstance("SHA-256")
      val entries = new java.util.ArrayList[Array[Byte]]()
      while (files.hasNext) {
        val f = files.next()
        entries.add(sha.digest(Codec.encode((f.getPath.toString, f.getLen, f.getModificationTime))
          .getBytes(java.nio.charset.StandardCharsets.UTF_8)))
      }
      entries.sort((a, b) => java.util.Arrays.compareUnsigned(a, b))
      entries.forEach(b => sha.update(b))
      java.util.HexFormat.of().formatHex(sha.digest())
    }
    try {
      assertEquals(original(), Storage.manifest(root.toString, conf))
      val leaf = root.resolve("part=two words/part-01.parquet")
      Storage.writeObject(conf, new org.apache.hadoop.fs.Path(leaf.toUri))(_.write(123))
      Files.createFile(root.resolve("_SUCCESS"))
      Files.createDirectory(root.resolve("empty"))
      Files.createFile(root.resolve("part-00.parquet"))
      val full = original()
      assertEquals(full, Storage.manifest(root.toString, conf))
      assertEquals(full, Storage.manifest(path.toString, conf))
      Files.createFile(root.resolve("new"))
      assertNotEquals(full, Storage.manifest(path.toString, conf))
      val link = root.resolve("alias")
      Files.createSymbolicLink(link, leaf)
      assertThrows(classOf[IllegalArgumentException], () => Storage.manifest(root.toString, conf))
      Files.delete(link)
      Files.createSymbolicLink(link, root)
      assertThrows(classOf[IllegalArgumentException], () => Storage.manifest(root.toString, conf))
      Files.delete(link)
    } finally org.apache.spark.util.Utils.deleteRecursively(root.toFile)
  }

  @Test def validatePackingAndTruncation(): Unit = {
    val totals = Array(Proof(10, 1), Proof(), Proof(20, 1))
    assertEquals(Vector((0, 1), (1, 3)), Archive.grouping(totals, 10))
    val packs = Array(Pack(0, "a", Array(0, 5), Array(Digest("first"))),
      Pack(1, "b", Array(0, 0, 9), Array(Digest(""), Digest("last"))))
    val checkpoint = Archive("app", packs)
    checkpoint.validate(totals)
    assertThrows(classOf[IllegalArgumentException], () =>
      checkpoint.copy(packs = packs.drop(1)).validate(totals))
    assertThrows(classOf[IllegalArgumentException], () =>
      checkpoint.copy(packs = Array(Pack(0, "a", Array(0, 5, 5, 4), Array.fill(3)(Digest(""))))).validate(totals))
    val bytes = Array[Byte](1, 2, 3, 4)
    val digest = java.util.HexFormat.of().formatHex(
      java.security.MessageDigest.getInstance("SHA-256").digest(bytes.take(2)))
    val stream = new Storage.Slice(new ByteArrayInputStream(bytes), 2, digest)
    assertArrayEquals(bytes.take(2), stream.readAllBytes())
    assertEquals(-1, stream.read())
    assertThrows(classOf[EOFException], () =>
      new Storage.Slice(new ByteArrayInputStream(bytes), 6, digest).readAllBytes())
  }
}
