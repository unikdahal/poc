package org.apache.spark.sql.ha

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.DriverManager
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.iceberg.BaseTable
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.rest.responses.{LoadTableResponse, LoadTableResponseParser}
import org.apache.iceberg.spark.SparkCatalog
import org.apache.spark.SparkConf
import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.util.Utils
import org.junit.Assert._
import org.junit.Test

class IcebergSnapshotsTest {
  private def restOptions(uri: String, file: String): Map[String, String] = Map(
    "spark.sql.catalog.polaris" -> classOf[SparkCatalog].getName,
    "spark.sql.catalog.polaris.type" -> "rest",
    "spark.sql.catalog.polaris.uri" -> uri,
    "spark.sql.catalog.polaris.warehouse" -> "test",
    "spark.sql.catalog.polaris.oauth2-server-uri" -> s"$uri/v1/oauth/tokens",
    "spark.sql.catalog.polaris.scope" -> "PRINCIPAL_ROLE:ALL",
    "spark.sql.catalog.polaris.credential-file" -> file)

  @Test def validateCatalogSettings(): Unit = {
    def check(options: Map[String, String]): Unit =
      IcebergSnapshots.configure(new SparkConf(false).setAll(options), options)
    val options = restOptions("https://catalog.example/api/catalog", "/mnt/secret")
    check(options)
    Seq("credential" -> "inline", "token" -> "inline", "header.Authorization" -> "inline",
      "credential-file" -> "relative", "uri" -> "http://127.0.0.1",
      "oauth2-server-uri" -> "http://catalog.example", "type" -> "hadoop").foreach {
      case (key, value) => assertThrows(classOf[IllegalArgumentException],
        () => check(options.updated(s"spark.sql.catalog.polaris.$key", value)))
    }
  }

  @Test def rebindAfterCatalogChanges(): Unit = {
    val dir = Files.createTempDirectory("ha-iceberg")
    val file = Files.writeString(dir.resolve("credential"), "test-client:fake-secret\n")
    val response = new AtomicReference[String]()
    val server = catalogServer(response)
    val options = restOptions(s"http://127.0.0.1:${server.getAddress.getPort}", file.toString) ++ Map(
      "mode" -> "local",
      "spark.sql.catalog.lake" -> classOf[SparkCatalog].getName,
      "spark.sql.catalog.lake.type" -> "hadoop",
      "spark.sql.catalog.lake.warehouse" -> dir.resolve("lake").toUri.toString)
    val conf = new SparkConf(false).setMaster("local[2]").setAppName("snapshot-test")
      .set("spark.driver.host", "127.0.0.1").set("spark.ui.enabled", "false")
      .set("spark.sql.warehouse.dir", dir.resolve("warehouse").toUri.toString)
      .setAll(options.filter(_._1.startsWith("spark.")))
    IcebergSnapshots.configure(conf, options)
    val url = s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1"
    val store = new RunStore(url, "admission")
    store.init("request")
    try {
      val spark = SparkSession.builder().config(conf).getOrCreate()
      try {
        spark.sparkContext.setLogLevel("WARN")
        spark.sql("CREATE NAMESPACE lake.sales")
        val output = "lake.sales.result"
        spark.sql(s"CREATE TABLE $output (id BIGINT) USING iceberg TBLPROPERTIES ('write.wap.enabled'='true')")
        Seq(false, true).foreach { concurrent =>
          val writes = new RunStore(url, "write-" + concurrent)
          try {
            writes.init("append")
            val first = writes.claim(600000, 3).get
            val sink = new IcebergAppend(spark, writes, first, output, "result", options)
            val n = spark.table(output).count()
            val decision = sink.stage(spark.range(0, 11, 1, 2).toDF())
            assertEquals(n, spark.table(output).count())
            assertThrows(classOf[IllegalArgumentException], () => writes.cancel())
            if (concurrent) spark.sql(s"INSERT INTO $output VALUES (999)")
            // Lose the driver after catalog commit but before the DB outcome.
            val published = sink.promote(decision)
            // Even if a matching WAP label is visible, a different elected
            // snapshot must not be accepted as the winner.
            assertThrows(classOf[IllegalArgumentException], () =>
              sink.promote(decision.copy(staged = decision.staged + 1)))
            writes.retry(first)
            assertTrue(writes.claim(600000, 1).isEmpty)
            assertEquals("FAILED", writes.status.state)
            assertThrows(classOf[IllegalArgumentException], () => writes.compact(0))
            writes.reconcile()
            val second = writes.claim(600000, 1).get
            val next = new IcebergAppend(spark.newSession(), writes, second, output, "result", options)
            next.publish(next.recover().get)
            assertEquals(published, Codec.decode(writes.read("output/result").get, classOf[PublishedAppend]))
            assertEquals(n + (if (concurrent) 12 else 11), spark.table(output).count())
            assertThrows(classOf[Fenced], () => sink.publish(decision))
          } finally writes.close()
        }
        val create = "CREATE TABLE lake.sales.orders (id INT) USING iceberg"
        spark.sql(create)
        val catalog = spark.sessionState.catalogManager.catalog("lake").asInstanceOf[SparkCatalog]
        def table: BaseTable = catalog.icebergCatalog()
          .loadTable(TableIdentifier.of("sales", "orders")).asInstanceOf[BaseTable]
        def publishMetadata(): Unit = response.set(LoadTableResponseParser.toJson(
          LoadTableResponse.builder().withTableMetadata(table.operations().current()).build()))
        val first = store.claim(600000, 3).get
        def query(session: SparkSession, owner: Owner, sql: String, step: String = "query"): Dataset[Row] = {
          val plan = IcebergSnapshots.bind(session.sessionState.sqlParser.parseQuery(sql),
            session, store, owner, step, if (sql.contains("lake."))
              options.updated("icebergTagRetentionSeconds", "3600") else options)
          val scans = plan.collect { case r: DataSourceV2Relation => r }
          assertTrue(scans.nonEmpty && scans.forall(IcebergSnapshots.isBound))
          Dataset.ofRows(session, plan)
        }
        val local = "SELECT lake.sales.orders.id FROM lake.sales.orders"
        val rest = "SELECT id FROM polaris.sales.orders"
        assertThrows(classOf[IllegalArgumentException], () => query(spark, first, local))
        spark.sql("INSERT INTO lake.sales.orders VALUES (11)")
        val original = table.currentSnapshot().snapshotId()
        publishMetadata()
        val transient = IcebergSnapshots.current(spark.sessionState.sqlParser.parseQuery(local),
          spark, options.updated("icebergTagRetentionSeconds", "3600"))
        assertEquals(List(Row(11)), Dataset.ofRows(spark, transient).collect().toList)
        assertFalse(table.refs().keySet().toArray.exists(_.toString.startsWith("ha_read_")))
        val encryption = KeyRef.admit(Files.write(dir.resolve("frame.key"), new Array[Byte](32)).toString)
        def policy(extra: (String, String)*) = new SqlOperations(spark,
          run => new RunStore(url, run), encryption, dir.resolve("results").toString,
          "snapshot-tests", options.updated("input.unrelated", dir.resolve("missing").toString) ++ extra)
        val denied = policy()
        val exact = policy("icebergReadTables" -> "lake.sales.orders")
        val ns = policy("icebergReadNamespaces" -> "lake.sales")
        val request = OperationId("tenant", "reader", UUID.randomUUID())
        // Neither a configured catalog nor a quoted, dotted name grants access.
        assertThrows(classOf[IllegalArgumentException], () => denied.execute(request, local))
        assertThrows(classOf[IllegalArgumentException], () =>
          exact.stream(request, "SELECT id FROM `lake.sales.orders`", StreamMode.Ordinary)(_ => ()))
        assertThrows(classOf[IllegalArgumentException], () =>
          exact.stream(request, local + " WHERE id IN (SELECT id FROM lake.sales.result)",
            StreamMode.Ordinary)(_ => ()))
        assertThrows(classOf[IllegalArgumentException], () => policy("icebergReadTables" -> "lake.sales.*"))
        val permitted = request.copy(handle = UUID.randomUUID())
        assertEquals(1L, ns.stream(permitted, local, StreamMode.Ordinary)(_ => ()).rows)
        assertEquals(1L, exact.execute(permitted, local).rows)
        assertEquals(Vector(Row(11)), exact.rows(permitted, 0))
        assertThrows(classOf[IllegalArgumentException], () => denied.fetch(permitted, 0))
        assertThrows(classOf[IllegalArgumentException], () => denied.acknowledge(permitted, 0))
        assertThrows(classOf[IllegalArgumentException], () => denied.recover(permitted))
        assertEquals(0, exact.acknowledged(permitted))
        val bound = query(spark, first, local)
        assertEquals(List(Row(11)), query(spark, first, rest, "rest").collect().toList)
        assertFalse(spark.sparkContext.getConf.toDebugString.contains("fake-secret"))
        val key = "iceberg/" + Digest("lake.sales.orders")
        val pin = Codec.decode(store.read(key).get, classOf[IcebergPin])
        val tag = "ha_read_" + Digest(store.status.application + "/lake.sales.orders")
        assertEquals(original, table.refs().get(tag).snapshotId())
        assertTrue(table.refs().get(tag).maxRefAgeMs() >= 3600000L)
        val splits = IcebergSplits.digest(bound.queryExecution.toRdd.partitions)
        assertTrue("Iceberg file task fingerprint", splits.isDefined)
        assertEquals(original, pin.snapshotId)
        assertEquals(table.uuid().toString, pin.uuid)
        spark.sql("INSERT INTO lake.sales.orders VALUES (22)")
        publishMetadata()
        assertEquals(2L, spark.table("lake.sales.orders").count())
        assertEquals(List(Row(11)), bound.collect().toList)
        store.retry(first)
        val retry = store.claim(600000, 3).get
        val replacement = spark.newSession()
        assertEquals(splits, IcebergSplits.digest(query(replacement, retry, local)
          .queryExecution.toRdd.partitions))
        assertEquals(List(Row(11)), query(replacement, retry, local).collect().toList)
        assertEquals(List(Row(11)), query(replacement, retry, rest, "rest").collect().toList)
        val join = "SELECT a.id FROM lake.sales.orders a JOIN lake.sales.orders b ON a.id=b.id"
        assertEquals(List(Row(11)), query(replacement, retry, join, "later").collect().toList)
        assertThrows(classOf[Fenced], () => query(spark, first, local))
        val db = DriverManager.getConnection(url)
        try {
          val remove = db.prepareStatement("DELETE FROM ha_artifacts WHERE item=? AND run_id=?")
          remove.setString(1, key)
          remove.setString(2, store.id)
          assertEquals(1, remove.executeUpdate())
        } finally db.close()
        val missing = assertThrows(classOf[IllegalArgumentException],
          () => query(replacement, retry, local))
        assertTrue(missing.getMessage.contains("Missing Iceberg pin"))
        assertTrue(store.read(key).isEmpty)
        val independent = new RunStore(url, permitted.run)
        try assertEquals(Some(Codec.encode(pin)), independent.read(key))
        finally independent.close()
        store.record(retry, key, Codec.encode(pin))
        Seq("lake.sales.orders.snapshots", "lake.sales.orders VERSION AS OF 1",
          "sales.orders", "other.sales.orders", "IDENTIFIER('lake.sales.orders')").foreach { source =>
          assertThrows(source, classOf[IllegalArgumentException],
            () => query(replacement, retry, s"SELECT * FROM $source"))
        }
        table.updateSchema().renameColumn("id", "changed").commit()
        assertEquals(List(Row(11)), query(replacement, retry, local).collect().toList)
        table.manageSnapshots().removeTag(tag).commit()
        table.expireSnapshots().expireSnapshotId(original).cleanExpiredFiles(false).commit()
        assertThrows(classOf[IllegalStateException], () => query(replacement, retry, local))
        spark.sql("DROP TABLE lake.sales.orders")
        spark.sql(create)
        spark.sql("INSERT INTO lake.sales.orders VALUES (99)")
        val changed = assertThrows(classOf[IllegalArgumentException],
          () => query(replacement, retry, local))
        assertTrue(changed.getMessage.contains("identity changed"))
      } finally spark.stop()
    } finally {
      server.stop(0)
      store.close()
      Utils.deleteRecursively(dir.toFile)
    }
  }

  // Exercise Iceberg's real REST client and OAuth flow against a loopback protocol
  // fixture. Serve current HadoopCatalog metadata so the scans read real data files.
  private def catalogServer(metadata: AtomicReference[String]): HttpServer = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", (exchange: HttpExchange) => {
      val body = new String(exchange.getRequestBody.readAllBytes(), UTF_8)
      val bearer = exchange.getRequestHeaders.getFirst("Authorization") == "Bearer test-token"
      val result = exchange.getRequestURI.getPath match {
        case "/v1/oauth/tokens" if body.contains("client_id=test-client") &&
            body.contains("client_secret=fake-secret") =>
          """{"access_token":"test-token","token_type":"Bearer","expires_in":3600}"""
        case "/v1/config" if bearer => """{"defaults":{},"overrides":{}}"""
        case "/v1/namespaces/sales/tables/orders" if bearer => metadata.get()
        case "/v1/namespaces/sales/tables/orders/metrics" if bearer => "{}"
        case _ => ""
      }
      val bytes = result.getBytes(UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      exchange.sendResponseHeaders(if (bytes.nonEmpty) 200 else 403, bytes.length)
      try exchange.getResponseBody.write(bytes) finally exchange.close()
    })
    server.start()
    server
  }
}
