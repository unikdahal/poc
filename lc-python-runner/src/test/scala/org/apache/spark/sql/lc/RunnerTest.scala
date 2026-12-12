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
      assertEquals((0L until 5).map(i => Row(2*i + 11)), q.collect().toList)
    } finally spark.conf.set("spark.comet.enabled", false)
  }
}
