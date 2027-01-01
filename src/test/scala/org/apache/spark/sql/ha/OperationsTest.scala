package org.apache.spark.sql.ha

import java.nio.file.Files
import java.sql.SQLException
import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit, TimeoutException}
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.Utils
import org.junit.Assert._
import org.junit.Test

class OperationsTest {
  @Test def transientMonitorAndSuppressedRollback(): Unit = {
    val lease = new LeaseMonitor(4000, System.nanoTime())
    var calls = 0
    assertEquals("ok", lease.renew {
      calls += 1
      if (calls <= 2) throw new SQLException("connection failure", "08006")
      "ok"
    })
    assertEquals(3, calls)
    val original = new SQLException("statement failure", "42000")
    assertSame(original, assertThrows(classOf[SQLException], () => lease.renew(throw original)))
    assertThrows(classOf[Fenced], () => lease.renew(throw new Fenced()))
    val blocked = new LeaseMonitor(300, System.nanoTime())
    assertThrows(classOf[TimeoutException], () => blocked.renew(Thread.sleep(5000L)))
    val rollback = new SQLException("rollback failure")
    RunStore.preserve(original)(throw rollback)
    assertSame(rollback, original.getSuppressed.head)
  }

  @Test def coexistingOperationsAndDurableArrowFetch(): Unit = {
    val dir = Files.createTempDirectory("ha-ops")
    val key = KeyRef.admit(Files.write(dir.resolve("key"), new Array[Byte](32)).toString)
    val url = s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1"
    val spark = SparkSession.builder().master("local[2]").appName("operations")
      .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", dir.toString)
      .withExtensions(RecoverySQL.install).getOrCreate()
    val workers = Executors.newFixedThreadPool(2)
    try {
      val started = new CountDownLatch(2)
      val drain = new CountDownLatch(1)
      val stopped = new CountDownLatch(2)
      val pipeline = new RangePipeline(RecoveryPolicy(Map.empty))
      val interruptedPipeline = new java.util.concurrent.atomic.AtomicBoolean()
      val caller = new Thread(new Runnable {
        override def run(): Unit = try {
          pipeline.run(0 until 6, spark) { i =>
            started.countDown()
            try require(drain.await(15, TimeUnit.SECONDS)) finally stopped.countDown()
            i
          }
        } catch {
          case _: InterruptedException => interruptedPipeline.set(stopped.getCount == 0)
        }
      })
      caller.start()
      try {
        assertTrue(started.await(10, TimeUnit.SECONDS))
        caller.interrupt()
      } finally drain.countDown()
      caller.join(15000)
      assertTrue(interruptedPipeline.get())
      assertThrows(classOf[IllegalArgumentException], () => pipeline.produce(require(false)))
      assertTrue(RangePipeline.metrics.contains("spark_ha_produce_active 0"))
      def service = new SqlOperations(spark, id => new RunStore(url, id), key,
        dir.resolve("objects").toString, "tests")
      val ops = service
      val handle = UUID.randomUUID()
      val a = OperationId("alpha", "alice", handle)
      val b = OperationId("beta", "alice", handle)
      val ready = new CountDownLatch(2)
      def submit(id: OperationId, n: Int) = workers.submit(new Callable[ArrowResult] {
        def call(): ArrowResult = {
          ready.countDown()
          require(ready.await(20, TimeUnit.SECONDS))
          ops.execute(id, s"SELECT id FROM range(0,$n,1,1)")
        }
      })
      val left = submit(a, 5000)
      val right = submit(b, 10)
      val result = left.get(90, TimeUnit.SECONDS)
      assertEquals(5000L, result.rows)
      assertEquals(2, result.pages.length)
      assertEquals(1, result.pages.map(_.obj.file).distinct.size)
      assertEquals(0, ops.acknowledged(a))
      assertThrows(classOf[IllegalArgumentException], () => ops.acknowledge(a, 1))
      assertEquals(1, ops.acknowledge(a, 0))
      assertEquals(1, service.acknowledge(a, 0))
      assertEquals(result, service.recover(a))
      assertEquals(1, service.acknowledged(a))
      assertThrows(classOf[IllegalArgumentException], () => service.deliveryRows(a, 0))
      assertEquals(4096L, service.deliveryRows(a, 1).head.getLong(0))
      assertThrows(classOf[IllegalArgumentException], () =>
        ops.acknowledge(a.copy(principal = "mallory"), 0))
      assertThrows(classOf[IllegalArgumentException], () =>
        ops.recover(a.copy(tenant = "unknown")))
      assertEquals(10L, right.get(90, TimeUnit.SECONDS).rows)
      assertEquals(4096L, service.rows(a, 1).head.getLong(0))
      val first = ops.fetch(a, 0)
      assertArrayEquals(first, service.fetch(a, 0))
      assertFalse(java.util.Arrays.equals(first, service.fetch(b, 0)))
      assertEquals(result, service.execute(a, "SELECT id FROM range(0,5000,1,1)"))
      assertThrows(classOf[IllegalArgumentException], () => ops.execute(a, "SELECT 1"))
      assertThrows(classOf[IllegalArgumentException], () =>
        ops.fetch(a.copy(principal = "mallory"), 0))
      assertEquals(1L, spark.sql("SELECT 42").count())
      val ordinary = new SqlOperations(spark, _ => throw new AssertionError("Ordinary used the DB"),
        key, dir.resolve("transient").toString, "tests")
      val routed = new SqlOperations(spark, _ => throw new AssertionError("Routing used the DB"),
        key, dir.resolve("transient").toString, "tests", Map("interactiveBypassMiB" -> "1"))
      // Reject trailing statements and commands even when their first
      // statement is a valid read. Exercise both real session parser paths.
      Seq("SELECT 1; SELECT 2", "SET spark.sql.shuffle.partitions=17",
          "SELECT 1; DROP TABLE other", "SELECT 1; /* hidden */ SELECT 3",
          "SELECT 1; -- comment\nSELECT 4").foreach { text =>
        Seq(StreamMode.Ordinary, StreamMode.ShuffleOnly).foreach { mode =>
          val request = a.copy(handle = UUID.randomUUID())
          assertThrows(classOf[org.apache.spark.sql.catalyst.parser.ParseException], () =>
            ops.stream(request, text, mode)(_ => fail("Command delivered rows")))
        }
      }
      Seq(StreamMode.Ordinary, StreamMode.ShuffleOnly).foreach { mode =>
        val valid = "SELECT 'a;b' AS text /* ; */ ; -- trailing comment"
        assertEquals(1L, ops.stream(a.copy(handle = UUID.randomUUID()), valid, mode)(_ => ()).rows)
      }
      assertThrows(classOf[org.apache.spark.sql.catalyst.parser.ParseException], () =>
        routed.interactive(a, "SELECT 1; SELECT 2"))
      assertTrue(routed.interactive(a, "SELECT id FROM range(100)").isDefined)
      assertTrue(routed.interactive(a, "SELECT id FROM range(2000000)").isEmpty)
      assertTrue(routed.interactive(a, "SELECT count(*) FROM range(100)").isEmpty)
      assertTrue(ordinary.interactive(a, "SELECT id FROM range(100)").isEmpty)
      var total = 0L
      val query = "SELECT id FROM range(0,5000,1,1)"
      val stream = ordinary.stream(a, query, StreamMode.Ordinary)(b => total += b.rows)
      assertEquals(5000L, total)
      assertEquals(2, stream.pages)
      assertFalse(Files.exists(dir.resolve("transient")))
      val interrupted = a.copy(handle = UUID.randomUUID())
      assertThrows(classOf[IllegalStateException], () =>
        ops.stream(interrupted, query, StreamMode.ShuffleOnly)(_ =>
          throw new IllegalStateException("consumer gone")))
      assertEquals(5000L, service.stream(interrupted, query, StreamMode.ShuffleOnly)(_ => ()).rows)
      val empty = a.copy(handle = UUID.randomUUID())
      assertEquals(0L, ops.execute(empty, "SELECT id FROM range(0)").rows)
      assertEquals(0, service.acknowledged(empty))
      assertThrows(classOf[IllegalArgumentException], () => service.acknowledge(empty, 0))
      assertThrows(classOf[IllegalArgumentException], () =>
        ops.execute(a.copy(handle = UUID.randomUUID()), "SELECT sum(cast(id AS DOUBLE)) FROM range(10)"))
      val samples = ops.prometheus.split("\n").iterator.filter(_.nonEmpty).map { line =>
        val Array(name, value) = line.split(" ")
        name -> value.toDouble
      }.toVector
      assertEquals(samples.size, samples.toMap.size)
      val totals = samples.toMap
      assertEquals(0.0, totals("spark_ha_active_queries"), 0.0)
      assertTrue(totals("spark_ha_published_result_bytes_total") > 0)
      assertTrue(totals("spark_ha_journal_calls_total") > 0)
      assertTrue(totals("spark_ha_result_reads_total") >= 3)
      assertFalse(ops.prometheus.contains("alice"))
      assertTrue(QueryScopes.current(spark).isEmpty)
      val files = Files.walk(dir)
      try assertFalse(files.anyMatch(p => p.toString.endsWith(".parquet"))) finally files.close()
    } finally {
      workers.shutdownNow()
      spark.stop()
      Utils.deleteRecursively(dir.toFile)
    }
  }

  @Test def tenantLimitsReleaseOnFailure(): Unit = {
    val gate = new EngineAdmission(2, 1, 0, 0L)
    gate.run("a") {
      assertThrows(classOf[java.util.concurrent.RejectedExecutionException], () =>
        gate.run("a")(fail("tenant cap")))
      gate.run("b") {
        assertThrows(classOf[java.util.concurrent.RejectedExecutionException], () =>
          gate.run("c")(fail("engine cap")))
      }
    }
    assertThrows(classOf[IllegalArgumentException], () => gate.run("b")(require(false)))
    gate.run("b") { assertTrue(gate.metrics.contains("spark_ha_active_queries 1")) }
    assertTrue(gate.metrics.contains("spark_ha_active_queries 0"))
  }

  @Test def compressedMetadata(): Unit = {
    val payload = Codec.encode(Array.fill(2000)(Proof(1024, 23)))
    val packed = RunStore.pack(payload)
    assertTrue(packed.length < payload.length / 8)
    assertEquals(payload, RunStore.unpack(packed))
    assertEquals("zstd:abc", RunStore.unpack(RunStore.pack("zstd:abc")))
  }
}
