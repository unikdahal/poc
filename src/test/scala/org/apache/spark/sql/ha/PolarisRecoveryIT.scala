package org.apache.spark.sql.ha

import java.nio.file.Paths
import java.util.UUID

import org.apache.spark.SparkConf
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.catalyst.analysis.CTESubstitution

/** Invoked by bin/test-polaris against a disposable, loopback-only Polaris catalog. */
object PolarisRecoveryIT {
  def main(args: Array[String]): Unit = {
    val base = s"http://127.0.0.1:${args(0).toInt}/api/catalog"
    val credential = Paths.get(args(1)).toAbsolutePath
    val options = Map(
      "mode" -> "local",
      "icebergTagRetentionSeconds" -> "3600",
      "spark.sql.catalog.polaris" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.polaris.type" -> "rest",
      "spark.sql.catalog.polaris.uri" -> base,
      "spark.sql.catalog.polaris.warehouse" -> "test",
      "spark.sql.catalog.polaris.oauth2-server-uri" -> s"$base/v1/oauth/tokens",
      "spark.sql.catalog.polaris.rest-metrics-reporting-enabled" -> "false",
      "spark.sql.catalog.polaris.scope" -> "PRINCIPAL_ROLE:ALL",
      "spark.sql.catalog.polaris.credential-file" -> credential.toString)
    val conf = new SparkConf(false).setMaster("local[2]").setAppName("ha-polaris")
      .set("spark.driver.host", "127.0.0.1").set("spark.ui.enabled", "false")
      .set("spark.sql.warehouse.dir", credential.resolveSibling("spark").toUri.toString)
      .setAll(options.filter(_._1.startsWith("spark.")))
    IcebergSnapshots.configure(conf, options)
    val store = new RunStore(s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1", "polaris")
    val spark = SparkSession.builder().config(conf).getOrCreate()
    try {
      spark.sparkContext.setLogLevel("WARN")
      val namespace = "sales" + UUID.randomUUID().toString.replace("-", "")
      val table = s"polaris.$namespace.orders"
      spark.sql(s"CREATE NAMESPACE polaris.$namespace")
      spark.sql(s"CREATE TABLE $table (id INT) USING iceberg")
      spark.sql(s"INSERT INTO $table VALUES (11)")
      store.init("immutable-query")
      def result(session: SparkSession, owner: Owner): Long = {
        val sql = s"WITH orders AS (SELECT id FROM $table) SELECT SUM(id) FROM orders"
        val parsed = CTESubstitution(session.sessionState.sqlParser.parseQuery(sql))
        val bound = IcebergSnapshots.bind(parsed, session, store, owner, "result", options)
        Driver.validateInputs(bound, Set.empty)
        val df = Dataset.ofRows(session, bound)
        Driver.checkDeterminism(df.queryExecution.analyzed)
        df.head().getLong(0)
      }
      val first = store.claim(300000, 2).get
      require(result(spark, first) == 11L)
      store.retry(first)
      spark.sql(s"INSERT INTO $table VALUES (31)")
      val replacement = spark.newSession()
      require(replacement.sql(s"SELECT SUM(id) FROM $table").head().getLong(0) == 42L)
      val owner = store.claim(300000, 3).get
      require(result(replacement, owner) == 11L)
      val sink = s"polaris.$namespace.result"
      spark.sql(s"CREATE TABLE $sink (id BIGINT) USING iceberg TBLPROPERTIES ('write.wap.enabled'='true')")
      val writer = new IcebergAppend(replacement, store, owner, sink, "result", options)
      val intent = writer.stage(replacement.range(0, 17, 1, 2).toDF())
      require(spark.table(sink).count() == 0)
      spark.sql(s"INSERT INTO $sink VALUES (100)")
      writer.promote(intent)
      store.retry(owner)
      val recovered = new IcebergAppend(spark.newSession(), store, store.claim(300000, 3).get,
        sink, "result", options)
      recovered.publish(recovered.recover().get)
      require(spark.table(sink).count() == 18)
      println("Polaris recovered an acknowledged Iceberg transaction without repeating the append.")
      println("Polaris snapshot recovery passed. Current sum 42, recovered sum 11.")
    } finally {
      try spark.stop() finally store.close()
    }
  }
}
