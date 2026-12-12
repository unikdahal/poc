package org.apache.spark.sql.lc

import java.nio.file.Files
import java.util.Base64

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.engine.spark.session.SparkSQLSessionManager
import org.apache.kyuubi.operation.FetchOrientation
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion
import org.apache.kyuubi.util.SignUtils
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.junit.Assert._
import org.junit.Test

class KyuubiTest {
  private val (key, public) = SignUtils.generateKeyPair()
  private val pinned = Base64.getEncoder.encodeToString(public.getEncoded)
  private val image = RunnerTest.image
  private val json =
    s"""{"publicKeys":["$pinned"], "users":{"alice":"tenant-1","bob":"tenant-2"},
        "tenants":{"tenant-1":{"m.echo":{"image":"$image","output":"x BIGINT","mode":"rows"}},
        "tenant-2":{"m.width":{"image":"$image","output":"x BIGINT","mode":"rows"}}}}"""
  private def load(data: String): KyuubiRegistry = {
    val path = Files.createTempFile("lc-registry", ".json")
    try {
      Files.writeString(path, data)
      KyuubiRegistry.load(path.toString)
    } finally Files.delete(path)
  }

  @Test def badRegistry(): Unit = {
    Seq(json.replace("rows", "other"), json.replace("tenant-1\",\"bob", "invalid\",\"bob"),
        json.replace("\"mode\":", "\"mode\":\"rows\",\"mode\":"),
        json + " {}").foreach { data =>
      assertThrows(classOf[Exception], () => { load(data); () })
    }
  }

  @Test def signedEngineSessions(): Unit = {
    val registry = load(json)
    val extensions = new RunnerExtensions {
      override private[lc] def resolve(s: SparkSession, name: String): Binding = registry.resolve(s, name)
    }
    val spark = SparkSession.builder().master("local[2]").appName("lc-kyuubi")
      .config("spark.ui.enabled", false)
      .config("spark.kyuubi.session.user.sign.enabled", true)
      .withExtensions(extensions).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try {
      val sql = "SELECT lc_python_runner(m.echo(id + 17)).x AS n FROM range(1)"
      spark.conf.set("kyuubi.session.user", "alice")
      assertThrows(classOf[AnalysisException], () => { spark.sql(sql); () })
      val engine = new SparkSQLSessionManager(spark)
      val config = new KyuubiConf()
      config.set("kyuubi.engine.share.level", "SERVER")
      config.set("kyuubi.engine.operation.log.dir.root", "target/kyuubi-logs")
      engine.initialize(config)
      engine.start()
      try {
        def run(user: String, signingUser: String, query: String, forgedKey: Boolean = false): Long = {
          val (privateKey, pub) = if (forgedKey) SignUtils.generateKeyPair() else (key, public)
          val handle = engine.openSession(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10, user,
            "", "127.0.0.1", Map(
              "kyuubi.session.sign.publickey" -> Base64.getEncoder.encodeToString(pub.getEncoded),
              "kyuubi.session.user.sign" -> SignUtils.signWithPrivateKey(signingUser, privateKey)))
          try {
            val session = engine.getSession(handle)
            val op = session.executeStatement(query, Map.empty, false, 30L)
            try {
              session.fetchResults(op, FetchOrientation.FETCH_NEXT, 10, false)
                .getResults.getColumns.get(0).getI64Val.getValues.get(0)
            } finally session.closeOperation(op)
          } finally engine.closeSession(handle)
        }
        assertEquals(17L, run("alice", "alice", sql))
        assertEquals(1L, run("bob", "bob", "SELECT lc_python_runner(m.width()).x FROM range(1)"))
        def denied(user: String, signer: String, forged: Boolean, message: String): Unit = {
          val error = assertThrows(classOf[Exception], () => { run(user, signer, sql, forged); () })
          assertTrue(error.toString, error.toString.contains(message))
        }
        denied("bob", "bob", false, "not registered")
        denied("alice", "bob", false, "invalid signed")
        denied("alice", "alice", true, "invalid signed")
        assertNull(spark.sparkContext.getLocalProperty("kyuubi.session.user"))
      } finally engine.stop()
    } finally spark.stop()
  }
}
