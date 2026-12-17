package org.apache.spark.sql.ha

import java.io.{ByteArrayInputStream, DataInputStream}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.{Base64, UUID}

/** The SQL itself must not enter the database, RPC errors or Spark job group.
  * Each registration attempt uses a fresh subkey, even on a lost commit reply. */
private[ha] final class OperationRegistry(key: KeyRef, domain: String) {
  private val max = 1024 * 1024

  def encrypt(id: OperationId, sql: String): String = {
    require(sql.length <= max && sql.trim.nonEmpty, "Invalid statement length")
    val text = sql.getBytes(UTF_8)
    require(text.length <= max && new String(text, UTF_8) == sql, "Invalid SQL encoding")
    val salt = UUID.randomUUID().toString
    val buffer = ByteBuffer.allocate(text.length + 4).putInt(text.length + 4).put(text)
    val wire = key.cipher(s"request/$domain/${id.run}/$salt", 1)
      .encode(buffer.array(), 0, 0L, 0, encodedBlock = true)
    salt + "." + Base64.getEncoder.encodeToString(wire)
  }

  def decrypt(id: OperationId, stored: String): String = {
    require(stored.length <= max * 2 && stored.indexOf('.') == 36, "Invalid registration")
    val salt = UUID.fromString(stored.take(36)).toString
    val wire = Base64.getDecoder.decode(stored.drop(37))
    val in = new DataInputStream(new ByteArrayInputStream(wire))
    val bytes = key.cipher(s"request/$domain/${id.run}/$salt", 1)
      .decodeFrame(in, in.readUnsignedByte(), 0, max + 4, None, None)
    require(in.read() == -1)
    new String(bytes, 4, bytes.length - 4, UTF_8)
  }
}
