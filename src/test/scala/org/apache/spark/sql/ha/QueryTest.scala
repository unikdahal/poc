package org.apache.spark.sql.ha

import org.apache.spark.sql.catalyst.expressions.{Alias, CurrentTimestamp, Literal, Rand}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{OneRowRelation, Project}
import org.junit.Assert._
import org.junit.Test

class QueryTest {
  @Test def adaptiveFanoutHonorsBoundsAndAvoidsSizeOverflow(): Unit = {
    val mib = 1024L * 1024
    val target = 64 * mib
    assertEquals(1, RetainedFanout.partitions(8, 8 * mib, target, 1))
    assertEquals(2, RetainedFanout.partitions(8, 8 * mib + 1, target, 1))
    assertEquals(4, RetainedFanout.partitions(8, mib, target, 4))
    assertEquals(2, RetainedFanout.partitions(2, mib, target, 4))
    assertEquals(200, RetainedFanout.partitions(200, 0L, target, 1))
    assertEquals(200, RetainedFanout.partitions(200, Long.MaxValue, target, 1))
    assertEquals(200, RetainedFanout.partitions(200, target + 1, target, 1))
  }

  @Test def preserveExplicitPushIntervals(): Unit = {
    val key = "spark.celeborn.client.push.limit.inFlight.sleepInterval"
    val settings = new org.apache.spark.SparkConf(false).setMaster("local[2]")
    assertEquals(1L, Batch.clientSettings(settings).clientPushLimitInFlightSleepDeltaMs)
    val shareRpc = "celeborn.client.retained.shareRpcWorkers.enabled"
    assertTrue(Batch.clientSettings(settings).getBoolean(shareRpc, false))
    assertFalse(Batch.clientSettings(settings.clone().set("spark." + shareRpc, "false"))
      .getBoolean(shareRpc, true))
    val dispatcher = "spark.celeborn.rpc.dispatcher.threads"
    val threads = Batch.clientSettings(settings).rpcDispatcherNumThreads(64)
    assertTrue(threads >= 3 && threads <= 8)
    assertFalse(settings.contains(dispatcher))
    val loops = math.min(8, math.max(2, Runtime.getRuntime.availableProcessors()))
    assertEquals(loops, Batch.clientSettings(settings).networkIoThreads("data"))
    assertEquals(Some(loops), Batch.clientSettings(settings).rpcIoThreads)
    val provisioned = Batch.clientSettings(settings.clone()
      .set("spark.celeborn.data.io.threads", "13")
      .set("spark.celeborn.rpc.io.threads", "11")
      .set("spark.celeborn.data.io.clientThreads", "16"))
    assertEquals(13, provisioned.networkIoThreads("data"))
    assertEquals(Some(11), provisioned.rpcIoThreads)
    assertEquals(16, provisioned.networkIoClientThreads("data"))
    assertFalse(settings.contains("spark.celeborn.data.io.threads"))
    assertEquals(12, Batch.clientSettings(settings.clone().set(dispatcher, "12"))
      .rpcDispatcherNumThreads(64))
    assertFalse(settings.contains(key))
    assertEquals(9L, Batch.clientSettings(settings.set(key, "9ms")).clientPushLimitInFlightSleepDeltaMs)
    assertThrows(classOf[IllegalArgumentException], () => Batch.clientSettings(settings.set(key, "0ms")))
  }

  @Test def remoteShuffleRequiresAuthentication(): Unit = {
    Seq("spark://example.org:7077", "k8s://https://kubernetes.default.svc:443").foreach { master =>
      val conf = new org.apache.spark.SparkConf(false).setMaster(master)
        .set("spark.celeborn.client.application.unregister.enabled", "false")
      assertThrows(classOf[IllegalArgumentException], () => Batch.shuffleSettings(conf))
      conf.set("spark.celeborn.auth.enabled", "true")
      assertTrue(Batch.shuffleSettings(conf).authEnabledOnClient)
    }
  }

  @Test def requireBoundInputs(): Unit = {
    def validate(sql: String): Unit =
      Driver.validateInputs(CatalystSqlParser.parseQuery(sql), Set("source"))
    validate("SELECT * FROM source")
    validate("SELECT * FROM range(3)")
    validate("SELECT * FROM source WHERE id IN (SELECT id FROM source)")
    validate("SELECT (SELECT MAX(id) FROM source) FROM source")
    validate("SELECT * FROM source s WHERE EXISTS (SELECT 1 FROM source x WHERE s.id=x.id)")
    Seq("SELECT * FROM other", "SELECT * FROM db.source", "SELECT * FROM parquet.`/unknown`",
      "SELECT * FROM source WHERE id IN (SELECT id FROM other)").foreach { sql =>
      assertThrows(classOf[IllegalArgumentException], () => validate(sql))
    }
  }

  @Test def queryIdentityAndCteAdmission(): Unit = {
    val query = "WITH totals AS (SELECT sum(id) n FROM source) SELECT n FROM totals"
    val parsed = org.apache.spark.sql.catalyst.analysis.CTESubstitution(
      CatalystSqlParser.parseQuery(query))
    Driver.validateInputs(parsed, Set("source"))
    assertThrows(classOf[IllegalArgumentException], () => Driver.validateInputs(parsed, Set.empty))
    val file = java.nio.file.Files.createTempFile("ha-query", ".sql")
    try {
      java.nio.file.Files.writeString(file, query)
      val settings = Map("sqlFile" -> file.toString, "requireProtection" -> "true")
      val first = Batch.queries(settings)
      assertEquals("result", first("steps"))
      assertEquals("result", first("requireProtection"))
      assertEquals(query, first("sql.result"))
      java.nio.file.Files.writeString(file, "SELECT 1")
      assertNotEquals(first, Batch.queries(settings))
      assertEquals(query, Batch.queries(Map("sql" -> query))("sql.result"))
      assertThrows(classOf[IllegalArgumentException], () => Batch.queries(settings + ("sql" -> query)))
      assertThrows(classOf[IllegalArgumentException], () => Batch.queries(settings + ("steps" -> "old")))
    } finally java.nio.file.Files.delete(file)
  }

  @Test def rejectVolatileFields(): Unit = {
    Driver.checkDeterminism(Project(Seq(Alias(Literal(2), "value")()), OneRowRelation()))
    Seq(CurrentTimestamp(), Rand(99L)).foreach { field =>
      assertThrows(classOf[IllegalArgumentException], () =>
        Driver.checkDeterminism(Project(Seq(Alias(field, "value")()), OneRowRelation())))
    }
  }

  @Test def unsafeSqlIsRejectedBeforePlanning(): Unit = {
    Seq("first(id)", "last(id)", "collect_list(id)", "collect_set(id)",
      "rand()", "uuid()", "current_timestamp()", "custom_udf(id)",
      "reflect('java.lang.System', 'nanoTime')").foreach { f =>
      assertThrows(f, classOf[IllegalArgumentException], () => Driver.validateInputs(
        CatalystSqlParser.parseQuery(s"SELECT $f FROM source"), Set("source")))
    }
    Seq("SELECT * FROM source LIMIT 1", "SELECT * FROM source OFFSET 1",
      "SELECT row_number() OVER (ORDER BY id) FROM source").foreach { q =>
      assertThrows(classOf[IllegalArgumentException], () => Driver.validateInputs(
        CatalystSqlParser.parseQuery(q), Set("source")))
    }
    assertThrows(classOf[IllegalArgumentException], () => Replay.checkText("SELECT DATE 'today'"))
  }
}
