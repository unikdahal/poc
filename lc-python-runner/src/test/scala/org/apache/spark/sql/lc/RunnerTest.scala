package org.apache.spark.sql.lc

import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.types._
import org.junit.{AfterClass, BeforeClass, Test}
import org.junit.Assert._

object RunnerTest {
  var spark: SparkSession = _
  val image: String = sys.env.getOrElse("LC_TEST_IMAGE", "sha256:" + "a" * 64)
  val single: StructType = StructType.fromDDL("x BIGINT")
  val functions: Map[String, Registration] = Map(
    "m.score" -> Registration(image, StructType.fromDDL("x BIGINT, valid BOOLEAN, label STRING")),
    "m.combine" -> Registration(image, single),
    "m.width" -> Registration(image, single),
    "m.total" -> Registration(image, single, summary = true),
    "m.first" -> Registration(image, single, summary = true),
    "m.bad" -> Registration(image, single),
    "m.wrong" -> Registration(image, single),
    "m.echo" -> Registration(image, single),
    "m.sleep" -> Registration(image, single),
    "m.scrubbed" -> Registration(image, single),
    "m.fields" -> Registration(image, StructType.fromDDL("x BIGINT, text STRING, flag BOOLEAN, amount DECIMAL(8,2)")),
    "other.double" -> Registration(sys.env.getOrElse("LC_OTHER_IMAGE", "sha256:" + "b" * 64), single))

  @BeforeClass def setup(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("runner-test")
      .config("spark.ui.enabled", false)
      .config("spark.sql.extensions", "org.apache.comet.CometSparkSessionExtensions," +
        classOf[RunnerExtensions].getName)
      .config("spark.sql.shuffle.partitions", 2)
      .config("spark.sql.adaptive.enabled", false)
      .config("spark.comet.enabled", false)
      .config("spark.comet.shuffle.enabled", false)
      .config("spark.comet.exec.range.enabled", true)
      .config("spark.memory.offHeap.enabled", true)
      .config("spark.memory.offHeap.size", "512m")
      .config("spark.comet.nativeLoadRequired", true)
      .config("spark.sql.columnVector.offheap.enabled", true)
      .config("spark.sql.inMemoryColumnarStorage.batchSize", 3)
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    Registry.install(spark, "tenant-1", functions)
  }
  @AfterClass def stop(): Unit = if (spark != null) spark.stop()
}

class RunnerTest {
  import RunnerTest._
  private def rows(sql: String): Seq[Row] = spark.sql(sql).collect().toList

  @Test def oneToOne(): Unit = {
    val q = spark.sql("""select id, upper(lc_python_runner(m.score(id)).label),
      lc_python_runner(m.score(id)).x + 10 from range(5)
      where lc_python_runner(m.score(id)).valid""")
    assertEquals(1, q.queryExecution.executedPlan.collect { case _: RunnerExec => 1 }.size)
    assertEquals(List(Row(2L, "2", 13L), Row(3L, "3", 14L), Row(4L, "4", 15L)), q.collect().toList)
  }

  @Test def executionMetrics(): Unit = {
    val q = spark.sql("select lc_python_runner(m.total(id), id % 2).x from range(9)")
    assertEquals(2, q.collect().length)
    val values = q.queryExecution.executedPlan.collectFirst { case r: RunnerExec => r.metrics }.get
    assertEquals(9L, values("inputRows").value)
    assertEquals(2L, values("groups").value)
    assertEquals(2L, values("outputRows").value)
    assertEquals(18L, values("outputBytes").value)
    assertTrue(values("inputBytes").value > 9L * 8)
    assertTrue(values("workers").value > 0)
  }

  @Test def nested(): Unit = {
    assertEquals(List(Row(8L), Row(12L)), rows("""select
      lc_python_runner(other.double(lc_python_runner(m.score(id * 2)).x + 3)).x from range(2)"""))
  }

  @Test def global(): Unit = {
    assertEquals(List(Row(45L)), rows("select lc_python_runner(m.total(id)).x from range(10)"))
  }

  @Test def grouped(): Unit = {
    assertEquals(List(Row(0L, 20L), Row(1L, 25L)), rows(
      "select id % 2 as k, lc_python_runner(m.total(id), id % 2).x from range(10) order by k"))
  }

  @Test def comet(): Unit = {
    spark.conf.set("spark.comet.enabled", true)
    try {
      val q = spark.sql("select lc_python_runner(m.score(id * 2)).x + 10 from range(5)")
      println(q.queryExecution.executedPlan)
      val plan = q.queryExecution.executedPlan
      assertEquals(2, plan.collect { case p if p.nodeName == "CometProject" => 1 }.size)
      assertTrue(plan.find(_.nodeName == "CometRange").isDefined)
      assertTrue(plan.find(_.nodeName == "RowToColumnar").isEmpty)
      assertEquals((0L until 5).map(i => Row(2*i + 11)), q.collect().toList)
    } finally spark.conf.set("spark.comet.enabled", false)
  }

  @Test def wholeRelation(): Unit = {
    assertEquals(List(Row(2L)), rows("""select lc_python_runner(m.width()).x
      from (select id, 'second' as b from range(1))"""))
  }

  @Test def computedArguments(): Unit = {
    assertEquals(List(Row(10L), Row(11L)), rows("""select
      lc_python_runner(m.combine(id * 2, coalesce(null, 10 - id))).x from range(2)"""))
  }

  @Test def nullsAndTypes(): Unit = {
    val q = """select lc_python_runner(m.fields(v, label, flag, cast(v as decimal(8,2)))) as value
      from values (1L, '東京', true), (NULL, NULL, NULL), (-2L, '', false) as t(v,label,flag)"""
    val expected = List(Row(Row(1L, "東京", true, new java.math.BigDecimal("1.00"))),
      Row(Row(null, null, null, null)), Row(Row(-2L, "", false, new java.math.BigDecimal("-2.00"))))
    assertEquals(expected, rows(q))
  }

  @Test def empty(): Unit = {
    assertTrue(rows("select lc_python_runner(m.score(id)).x from range(0)").isEmpty)
    assertEquals(List(Row(0L)), rows("select lc_python_runner(m.total(id)).x from range(0)"))
    assertTrue(rows("select lc_python_runner(m.total(id), id).x from range(0)").isEmpty)
  }

  @Test def manyGroupsAcrossChunks(): Unit = {
    val result = rows("""select id % 37 as k,
      lc_python_runner(m.total(1L), id % 37).x as n from range(37000)""")
    assertEquals(37, result.size)
    assertEquals((0L until 37).map(k => Row(k, 1000L)).toSet, result.toSet)
  }

  @Test def nullAndComputedKeys(): Unit = {
    val result = rows("""select lower(region) as k, dayofmonth(ts) as d,
      lc_python_runner(m.total(v), lower(region), dayofmonth(ts)).x from values
      (1L, 'East', date'2024-01-01'), (2L,'EAST',date'2024-01-01'),
      (4L,NULL,date'2024-01-01'), (8L,NULL,date'2024-01-02') as t(v,region,ts)""")
    assertEquals(Set(Row("east", 1, 3L), Row(null, 1, 4L), Row(null, 2, 8L)), result.toSet)
  }

  @Test def multiChunkEarlyReturn(): Unit = {
    assertEquals(List(Row(0L)), rows("select lc_python_runner(m.first(id)).x from range(0, 20000, 1, 1)"))
  }

  @Test def analysisFailures(): Unit = {
    Seq("lc_python_runner(id)", "lc_python_runner(score(id))", "lc_python_runner(m.missing(id))",
        "lc_python_runner(m.score(explode(array(id))))", "lc_python_runner(m.total(id), sum(id))",
        "lc_python_runner(m.score(id)).missing", "lc_python_runner(m.score(no_such_column))",
        "id, lc_python_runner(m.total(id))").foreach { expr =>
      assertThrows(expr, classOf[AnalysisException], () => {
        spark.sql(s"select $expr from range(2)").queryExecution.analyzed
        ()
      })
    }
  }

  @Test def tenantScope(): Unit = {
    val second = spark.newSession()
    Registry.install(second, "tenant-2", Map("m.echo" -> functions("m.echo")))
    assertThrows(classOf[AnalysisException], () => {
      second.sql("select lc_python_runner(m.score(id)) from range(1)")
      ()
    })
    assertThrows(classOf[IllegalArgumentException], () => Registry.install(second, "changed", functions))
  }

  @Test def diagnostics(): Unit = {
    Seq("bad" -> "before failure", "wrong" -> "expected 1 rows").foreach { case (fn, expected) =>
      val ex = assertThrows(classOf[Exception], () => {
        rows(s"select lc_python_runner(m.$fn(id)).x from range(1)")
        ()
      })
      val visible = sys.env.get("LC_DIAGNOSTIC_TAIL").contains("1")
      assertEquals(ex.toString, visible, ex.toString.contains(expected))
      if (!visible) assertTrue(ex.toString.contains("Guest diagnostics hidden"))
    }
  }

  @Test def columnarParquetAndReuse(): Unit = {
    val dir = java.nio.file.Files.createTempDirectory("runner-parquet").toFile
    try {
      spark.range(20000).coalesce(1).write.parquet(dir + "/input")
      spark.read.parquet(dir + "/input").createOrReplaceTempView("files")
      val q = spark.sql("select id, lc_python_runner(m.echo(id)).x as echoed from files")
      val runner = q.queryExecution.executedPlan.collectFirst { case r: RunnerExec => r }.get
      assertTrue(runner.child.supportsColumnar)
      assertFalse(runner.child.nodeName == "RowToColumnar")
      val out = q.collect()
      assertEquals(20000, out.length)
      assertTrue(out.forall(row => row.getLong(0) == row.getLong(1)))
    } finally {
      spark.catalog.dropTempView("files")
      org.apache.spark.util.Utils.deleteRecursively(dir)
    }
  }

  @Test def nativeGroupsAndBatches(): Unit = {
    spark.conf.set("spark.comet.enabled", true)
    spark.conf.set("spark.sql.adaptive.enabled", true)
    try {
      val q = spark.sql("""select id % 4 as k,
        lc_python_runner(m.total(id), id % 4).x + 1 as n from range(24000)""")
      val expected = (0L until 4).map(k => Row(k, (k until 24000L by 4).sum + 1)).toSet
      assertEquals(expected, q.collect().toSet)
    } finally {
      spark.conf.set("spark.comet.enabled", false)
      spark.conf.set("spark.sql.adaptive.enabled", false)
    }
  }

  @Test def offHeapOnShortReadAndNativeReuse(): Unit = {
    val before = CometBridge.allocatedBytes()
    spark.conf.set("spark.comet.enabled", true)
    try {
      val q = spark.sql("select id, lc_python_runner(m.score(id)).x from range(20000)")
      val out = q.collect()
      assertEquals(20000, out.length)
      assertTrue(out.forall(r => r.getLong(0) + 1 == r.getLong(1)))
      assertEquals(1, q.take(1).length)
    } finally spark.conf.set("spark.comet.enabled", false)
    assertEquals(before, CometBridge.allocatedBytes())
  }

  @Test def sparkCancellation(): Unit = {
    val sc = spark.sparkContext
    val pool = java.util.concurrent.Executors.newSingleThreadExecutor()
    val group = "lc-cancel-test"
    val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30)
    try {
      val running = pool.submit(new java.util.concurrent.Callable[Seq[Row]] {
        override def call(): Seq[Row] = {
          sc.setJobGroup(group, "cancel a waiting Python worker", interruptOnCancel = true)
          try rows("select lc_python_runner(m.sleep(id)).x from range(1)")
          finally sc.clearJobGroup()
        }
      })
      while (Worker.activeCount == 0 && !running.isDone && System.nanoTime() < deadline) Thread.sleep(50)
      assertTrue("worker did not start", Worker.activeCount > 0)
      sc.cancelJobGroup(group)
      val ex = assertThrows(classOf[java.util.concurrent.ExecutionException], () => {
        running.get(15, java.util.concurrent.TimeUnit.SECONDS)
        ()
      })
      assertTrue(ex.toString, ex.toString.toLowerCase.contains("cancel"))
      while (Worker.activeCount > 0 && System.nanoTime() < deadline) Thread.sleep(50)
      assertEquals("worker not released", 0, Worker.activeCount)
    } finally {
      sc.cancelJobGroup(group)
      pool.shutdownNow()
    }
  }

  @Test def nativeToSparkRows(): Unit = {
    spark.conf.set("spark.comet.enabled", true)
    try {
      val q = spark.sql("select lc_python_runner(m.echo(id)) from range(9)")
      assertTrue(q.queryExecution.executedPlan.find(_.nodeName == "CometRange").isDefined)
      assertEquals((0L until 9).map(i => Row(Row(i))), q.collect().toList)
    } finally spark.conf.set("spark.comet.enabled", false)
  }

  @Test def sparkToNative(): Unit = {
    spark.conf.set("spark.comet.enabled", true)
    spark.conf.set("spark.comet.exec.range.enabled", false)
    try {
      val q = spark.sql("select lc_python_runner(m.echo(id)).x + 1 from range(3)")
      val plan = q.queryExecution.executedPlan
      assertTrue(plan.find(_.nodeName == "RowToColumnar").isDefined)
      assertTrue(plan.find(_.nodeName == "CometProject").isDefined)
      assertEquals(List(Row(1L), Row(2L), Row(3L)), q.collect().toList)
    } finally {
      spark.conf.set("spark.comet.enabled", false)
      spark.conf.set("spark.comet.exec.range.enabled", true)
    }
  }

  @Test def groupedAlignment(): Unit = {
    val result = rows("""select id, lc_python_runner(m.echo(id), id % 5).x
                         from range(250)""")
    assertEquals(250, result.size)
    assertTrue(result.forall(r => r.getLong(0) == r.getLong(1)))
  }

  @Test def groupedWhere(): Unit = {
    val q = spark.sql("""select id % 2 as k, lc_python_runner(m.total(id), id % 2).x
      from range(10) where lc_python_runner(m.total(id), id % 2).x > 20""")
    assertEquals(1, q.queryExecution.executedPlan.collect { case _: RunnerExec => 1 }.size)
    assertEquals(List(Row(1L, 25L)), q.collect().toList)
  }

  @Test def dataMinimization(): Unit = {
    val q = spark.sql("""select lc_python_runner(m.scrubbed(v)).x
      from (select if(id % 2 = 0, id, null) as v, id * 4 as secret from range(40))""")
    val e = q.queryExecution.analyzed.collectFirst { case e: Evaluate => e }.get
    assertTrue(e.pass.isEmpty)
    assertEquals(1, e.child.output.size)
    assertEquals((0L until 40).map(i => if (i % 2 == 0) Row(i) else Row(null: Any)), q.collect().toList)
  }

  @Test def samePackageAndThreeLevels(): Unit = {
    val result = rows("""select lc_python_runner(m.score(
      lc_python_runner(m.score(lc_python_runner(m.score(id)).x)).x)).x
      from range(0, 3, 1, 1)""")
    assertEquals(List(Row(3L), Row(4L), Row(5L)), result)
  }

  @Test def sharedViewChecksTenantBinding(): Unit = {
    val other = spark.newSession()
    Registry.install(other, "tenant-2", Map("m.echo" -> functions("m.echo")))
    spark.sql("select lc_python_runner(m.echo(id)).x as x from range(2)")
      .createOrReplaceGlobalTempView("lc_shared_binding")
    try {
      assertEquals(List(Row(0L), Row(1L)), rows("select x from global_temp.lc_shared_binding"))
      val ex = assertThrows(classOf[AnalysisException], () => {
        other.sql("select x from global_temp.lc_shared_binding").queryExecution.analyzed
        ()
      })
      assertTrue(ex.getMessage, ex.getMessage.contains("cannot cross tenant"))
    } finally spark.catalog.dropGlobalTempView("lc_shared_binding")
  }
}
