package org.apache.spark.sql.ha

import java.nio.file.Files
import java.nio.ByteBuffer
import java.util.{Optional, UUID}
import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.JavaConverters._

import org.apache.arrow.flight._
import org.apache.arrow.flight.auth.BasicServerAuthHandler
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.memory.RootAllocator
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.Utils
import org.junit.Assert._
import org.junit.Test

class RecoveryFlightTest {
  @Test def endpointsSurviveServerReplacement(): Unit = {
    val dir = Files.createTempDirectory("flight-recovery")
    val url = s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1"
    val key = KeyRef.admit(Files.write(dir.resolve("key"), new Array[Byte](32)).toString)
    val spark = SparkSession.builder().master("local[2]").appName("flight")
      .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", dir.toString)
      .withExtensions(RecoverySQL.install).getOrCreate()
    val allocator = new RootAllocator(64L << 20)
    val handle = UUID.randomUUID()
    val auth = new BasicServerAuthHandler(new BasicServerAuthHandler.BasicAuthValidator {
      override def getToken(user: String, password: String): Array[Byte] = {
        require(password == "test" && Set("alice", "bob")(user))
        user.getBytes(UTF_8)
      }
      override def isValid(token: Array[Byte]): Optional[String] =
        Optional.ofNullable(Option(token).map(new String(_, UTF_8))
          .filter(Set("alice", "bob")).orNull)
    })
    def connect[A](user: String)(f: FlightClient => A): A = {
      val service = new SqlOperations(spark, id => new RunStore(url, id), key,
        dir.resolve("objects").toString, "tests")
      val producer = new RecoveryFlightProducer(service, "tenant", allocator, _ => handle)
      val server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
        producer).authHandler(auth).build().start()
      try {
        val client = FlightClient.builder(allocator,
          Location.forGrpcInsecure("127.0.0.1", server.getPort)).build()
        try {
          client.authenticateBasic(user, "test")
          f(client)
        } finally client.close()
      } finally server.close()
    }
    def read(client: FlightClient, ticket: Ticket): Vector[Long] = {
      val stream = client.getStream(ticket)
      val values = Vector.newBuilder[Long]
      try {
        while (stream.next()) {
          val root = stream.getRoot
          (0 until root.getRowCount).foreach(i =>
            values += root.getVector(0).getObject(i).asInstanceOf[Long])
        }
        values.result()
      } finally stream.close()
    }
    try {
      val tickets = connect("alice") { client =>
        val result = new FlightSqlClient(client).execute("SELECT id FROM range(0,5000,1,1)")
        assertEquals(5000L, result.getRecords)
        val pages = result.getEndpoints.asScala.map(_.getTicket).toVector
        assertEquals(1, pages.size)
        val stream = client.getStream(pages.head)
        try {
          assertTrue(stream.next())
          assertEquals(4096, stream.getRoot.getRowCount)
        } finally stream.close()
        pages
      }
      connect("alice") { client =>
        assertEquals((0L until 5000L).toVector, tickets.flatMap(read(client, _)))
        def body(length: Int) = ByteBuffer.allocate(length)
          .putLong(handle.getMostSignificantBits).putLong(handle.getLeastSignificantBits)
        (1 to 2).foreach { _ =>
          val response = client.doAction(new Action(RecoveryFlightProducer.Ack,
            body(20).putInt(0).array())).asScala.toVector
          assertEquals(1, ByteBuffer.wrap(response.head.getBody).getInt())
        }
      }
      connect("alice") { client =>
        assertThrows(classOf[FlightRuntimeException], () => read(client, tickets.head))
        val repeated = new FlightSqlClient(client).execute("SELECT id FROM range(0,5000,1,1)")
        assertEquals(904L, repeated.getRecords)
        assertEquals((4096L until 5000L).toVector, read(client, repeated.getEndpoints.get(0).getTicket))
        val lookup = client.doAction(new Action(RecoveryFlightProducer.Lookup,
          ByteBuffer.allocate(16).putLong(handle.getMostSignificantBits)
            .putLong(handle.getLeastSignificantBits).array())).asScala.toVector
        val bytes = ByteBuffer.wrap(lookup.head.getBody)
        assertEquals(1, bytes.getInt())
        val info = FlightInfo.deserialize(bytes.slice())
        assertEquals(904L, info.getRecords)
        assertEquals((4096L until 5000L).toVector, read(client, info.getEndpoints.get(0).getTicket))
      }
      connect("bob") { client =>
        assertThrows(classOf[FlightRuntimeException], () => read(client, tickets.last))
      }
    } finally {
      spark.stop()
      allocator.close()
      Utils.deleteRecursively(dir.toFile)
    }
  }
}
