package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets.UTF_8
import org.apache.arrow.flight._
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator
import org.apache.arrow.memory.RootAllocator
import org.apache.spark.sql.SparkSession

/** A separate, killable Spark driver and Flight endpoint. Only the test's
  * loopback token, journal, key and result objects survive process loss. */
object AdbcServerIT {
  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    val spark = SparkSession.builder().master("local[2]").appName("adbc")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .withExtensions(RecoverySQL.install).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addSparkListener(new org.apache.spark.scheduler.SparkListener {
      override def onJobStart(event: org.apache.spark.scheduler.SparkListenerJobStart): Unit = {
        // Admission and snapshot binding have committed, result publication has not.
        if (Files.deleteIfExists(root.resolve("crash-on-submit"))) Runtime.getRuntime.halt(46)
      }
    })
    val (url, properties) = args(1) match {
      case "postgres" => JournalMigrations.settings
      case "h2" => (s"jdbc:h2:file:$root/journal;WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE",
        new java.util.Properties())
    }
    val operations = new SqlOperations(spark, id => new RunStore(url, id, properties),
      KeyRef.admit(root.resolve("key").toString), root.resolve("results").toString, "adbc-test",
      Map("interactiveBypassMiB" -> "1", "leaseSeconds" -> "10"))
    val expected = "Bearer " + Files.readString(root.resolve("token"))
    val auth = new CallHeaderAuthenticator {
      override def authenticate(headers: CallHeaders): CallHeaderAuthenticator.AuthResult = {
        if (headers.get("authorization") != expected) throw CallStatus.UNAUTHENTICATED.toRuntimeException
        new CallHeaderAuthenticator.AuthResult {
          override def getPeerIdentity(): String = "alice"
        }
      }
    }
    val allocator = new RootAllocator(128L << 20)
    val producer = new RecoveryFlightProducer(operations, "test", allocator,
      RecoveryFlightProducer.requestId _)
    val server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
      .middleware(RecoveryFlightProducer.RequestKey, RecoveryFlightProducer.Requests)
      .headerAuthenticator(auth).build().start()
    Files.writeString(root.resolve("port"), server.getPort.toString, UTF_8)
    try server.awaitTermination() finally {
      server.close()
      allocator.close()
      spark.stop()
    }
  }
}
