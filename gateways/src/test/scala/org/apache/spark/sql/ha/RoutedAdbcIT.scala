package org.apache.spark.sql.ha

import java.nio.file.{Files, Path, Paths}

import org.apache.arrow.flight._
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator
import org.apache.arrow.memory.RootAllocator
import org.apache.hadoop.conf.Configuration
import org.apache.kyuubi.shaded.hive.service.rpc.thrift._
import org.apache.kyuubi.shaded.thrift.protocol.TBinaryProtocol
import org.apache.kyuubi.shaded.thrift.transport.TSocket
import org.apache.spark.sql.SparkSession

/** Disposable loopback identities only. Flight runs in a JVM with no SparkContext.
  * The two real engines share PostgreSQL, the result directory and a test key.
  */
object RoutedAdbcIT {
  private val policy = Map("leaseSeconds" -> "10", "recoveryWaitSeconds" -> "35")
  private val release = "routed-test"
  private lazy val journal = JournalMigrations.settings
  private def store(run: String): RunStore = new RunStore(journal._1, run, journal._2)
  private def key(root: Path) = KeyRef.admit(root.resolve("key").toString)

  def engine(spark: SparkSession, root: Path, first: Boolean): SqlOperations = {
    if (first) spark.sparkContext.addSparkListener(new org.apache.spark.scheduler.SparkListener {
      override def onJobStart(event: org.apache.spark.scheduler.SparkListenerJobStart): Unit = {
        Files.createFile(root.resolve("lost-engine"))
        Runtime.getRuntime.halt(47)
      }
    })
    new SqlOperations(spark, store, key(root), root.resolve("results").toString, release, policy)
  }

  private def connect(root: Path, id: OperationId): KyuubiBinding = {
    require(id.tenant == "tenant" && id.principal == "alice")
    val name = if (Files.exists(root.resolve("lost-engine"))) "second" else "first"
    val port = Files.readString(root.resolve(name + ".port")).trim.toInt
    val socket = new TSocket("127.0.0.1", port, 60000)
    try {
      socket.open()
      val api = new TCLIService.Client(new TBinaryProtocol(socket))
      val open = new TOpenSessionReq(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10)
      open.setUsername("alice")
      open.setConfiguration(new java.util.HashMap[String,String]())
      val response = api.OpenSession(open)
      require(response.isSetSessionHandle)
      new KyuubiBinding {
        override val tenant = "tenant"
        override val principal = "alice"
        override val client = api
        override val session = response.getSessionHandle
        override def close(): Unit = try {
          client.CloseSession(new TCloseSessionReq(session))
          ()
        } finally socket.close()
      }
    } catch {
      case t: Throwable => socket.close(); throw t
    }
  }

  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    val expected = "Bearer " + Files.readString(root.resolve("token"))
    val auth = new CallHeaderAuthenticator {
      override def authenticate(headers: CallHeaders): CallHeaderAuthenticator.AuthResult = {
        if (headers.get("authorization") != expected) throw CallStatus.UNAUTHENTICATED.toRuntimeException
        new CallHeaderAuthenticator.AuthResult {
          override def getPeerIdentity(): String = "alice"
        }
      }
    }
    val ops = new KyuubiFlightOperations(new Configuration(), store, key(root),
      root.resolve("results").toString, release, policy, id => connect(root, id))
    val allocator = new RootAllocator(128L << 20)
    val producer = new RecoveryFlightProducer(
      (user: String) => RecoveryFlightProducer.Session("tenant", ops), allocator,
      RecoveryFlightProducer.requestId _)
    val server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
      .middleware(RecoveryFlightProducer.RequestKey, RecoveryFlightProducer.Requests)
      .headerAuthenticator(auth).build().start()
    Files.writeString(root.resolve("flight.port"), server.getPort.toString)
    try server.awaitTermination() finally {
      server.close()
      allocator.close()
    }
  }
}
