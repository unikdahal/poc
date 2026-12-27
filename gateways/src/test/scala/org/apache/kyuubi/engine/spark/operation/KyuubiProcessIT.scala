package org.apache.kyuubi.engine.spark.operation

import java.nio.file.{Files, Paths}
import scala.collection.JavaConverters._
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_OPERATION_HANDLE_KEY
import org.apache.kyuubi.engine.spark.SparkTBinaryFrontendService
import org.apache.kyuubi.service.Serverable
import org.apache.kyuubi.shaded.hive.service.rpc.thrift._
import org.apache.kyuubi.shaded.thrift.protocol.TBinaryProtocol
import org.apache.kyuubi.shaded.thrift.transport.TSocket
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.ha.{KeyRef, RunStore, SqlOperations}

/** Loopback-only engine transport. The external Kyuubi server is the trust
  * boundary in deployments. NOSASL and fixture identities are test-only. */
object KyuubiProcessIT {
  def main(args: Array[String]): Unit = {
    if (args(0) == "client") {
      read(args(1).toInt, args(2), args(3).toInt)
      return
    }
    val root = Paths.get(args(1))
    val spark = SparkSession.builder().master("local[2]").appName("kyuubi-rpc")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.sql.extensions", "org.apache.spark.sql.ha.HAExtensions").getOrCreate()
    val url = s"jdbc:h2:file:$root/journal;WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE"
    val routed = Set("first", "second").contains(args(0))
    val operations = if (routed)
      org.apache.spark.sql.ha.RoutedAdbcIT.engine(spark, root, args(0) == "first")
    else new SqlOperations(spark, id => new RunStore(url, id),
      KeyRef.admit(root.resolve("key").toString), root.resolve("results").toString, "kyuubi-test")
    val conf = new KyuubiConf(false)
      .set(KyuubiConf.FRONTEND_THRIFT_BINARY_BIND_HOST.key, "127.0.0.1")
      .set(KyuubiConf.FRONTEND_THRIFT_BINARY_BIND_PORT.key, "0")
      .set(KyuubiConf.AUTHENTICATION_METHOD.key, "NOSASL")
    val engine = new Serverable("recovery-rpc") {
      override val backendService = new RecoveringBackendService(spark, session => {
        require(session.user == "alice")
        "tenant" -> operations
      })
      override val frontendServices = Seq(new SparkTBinaryFrontendService(this))
      override def stopServer(): Unit = stop()
    }
    engine.initialize(conf)
    engine.start()
    try {
      val url = engine.frontendServices.head.connectionUrl
      Files.writeString(root.resolve(if (routed) args(0) + ".port" else "port"), url.split(":").last)
      new java.util.concurrent.CountDownLatch(1).await()
    } finally {
      engine.stop()
      spark.stop()
    }
  }

  private def read(port: Int, handle: String, count: Int): Unit = {
    val transport = new TSocket("127.0.0.1", port, 60000)
    transport.open()
    try {
      val client = new TCLIService.Client(new TBinaryProtocol(transport))
      val open = new TOpenSessionReq(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10)
      open.setUsername("alice")
      open.setConfiguration(new java.util.HashMap[String,String]())
      val session = client.OpenSession(open)
      require(session.isSetSessionHandle, session.getStatus.toString)
      val statement = new TExecuteStatementReq(session.getSessionHandle,
        "SELECT id FROM range(0,5000,1,1)")
      statement.setRunAsync(false)
      statement.setConfOverlay(Map(KYUUBI_OPERATION_HANDLE_KEY -> handle).asJava)
      val execution = client.ExecuteStatement(statement)
      require(execution.isSetOperationHandle, execution.getStatus.toString)
      val fetch = client.FetchResults(new TFetchResultsReq(execution.getOperationHandle,
        TFetchOrientation.FETCH_NEXT, count))
      require(fetch.isSetResults, fetch.getStatus.toString)
      val ids = fetch.getResults.getColumns.get(0).getI64Val.getValues.asScala.map(_.longValue)
      require(ids == (0L until count.toLong), s"Invalid Thrift result of size ${ids.size}")
      println(s"KYUUBI VERIFIED rows=$count")
    } finally transport.close()
  }
}
