package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.{Properties, UUID}
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}
import scala.collection.JavaConverters._
import scala.util.Random

import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.arrow.ArrowConverters

/** Real provisional Arrow API in all arms. Cohorts never share an operation.
  * Sample CPU across the actual engine and executor processes once per wave.
  */
object MatchedBenchmark {
  private def table(i: Int) = s"lake.sales.fact$i"
  private val total = 1000000L
  private def query(i: Int) = s"SELECT k, sum(id), count(*) FROM ${table(i)} GROUP BY k"
  private val threads = java.lang.management.ManagementFactory.getThreadMXBean

  def main(args: Array[String]): Unit = {
    val Array(endpoint, dir, master, phases, warmups, trials, seed) = args
    val distributed = master.startsWith("spark://")
    val width = if (distributed) 4 else 1
    val options = Map("spark.sql.catalog.lake" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.lake.type" -> "hadoop",
      "celebornRetentionSeconds" -> "600",
      "spark.sql.catalog.lake.warehouse" -> Paths.get(dir, "lake").toUri.toString)
    val conf = new SparkConf(false).setMaster(master).setAppName("matched-recovery")
      .setAll(options.filter(_._1.startsWith("spark.")))
      .set("spark.sql.catalog.lake.cache-enabled", "false")
      .set("spark.sql.extensions", classOf[HAExtensions].getName + ",org.apache.comet.CometSparkSessionExtensions")
      .set("spark.plugins", "org.apache.spark.CometPlugin")
      .set("spark.shuffle.manager", "org.apache.spark.sql.comet.execution.shuffle.CometCelebornShuffleManager")
      .set("spark.celeborn.master.endpoints", "127.0.0.1:" + endpoint)
      .set("spark.celeborn.auth.enabled", "true")
      .set("spark.celeborn.client.shuffle.compression.codec", "NONE")
      .set("spark.celeborn.client.push.limit.inFlight.sleepInterval", "1ms")
      .set("spark.celeborn.client.io.shareEventLoops.enabled", "true")
      .set("spark.comet.enabled", "true").set("spark.comet.exec.enabled", "true")
      .set("spark.comet.nativeLoadRequired", "true")
      .set("spark.comet.scan.icebergNative.enabled", "true")
      .set("spark.comet.shuffle.mode", "native").set("spark.comet.shuffle.enabled", "true")
      .set("spark.memory.offHeap.enabled", "true").set("spark.memory.offHeap.size", "384m")
      .set("spark.sql.shuffle.partitions", "8").set("spark.ui.enabled", "false")
      .set("spark.scheduler.mode", "FAIR").set("spark.ha.maxQueries", "4")
      .set("spark.ha.maxTenantQueries", "2")
      .set("spark.sql.adaptive.localShuffleReader.enabled", "false")
      .set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "false")
      .set("spark.sql.warehouse.dir", dir + "/warehouse")
    if (distributed) {
      conf.set("spark.executor.memory", "640m").set("spark.executor.cores", "1")
        .set("spark.cores.max", "2").set("spark.driver.host", "127.0.0.1")
        .set("spark.executor.extraJavaOptions", sys.env("HA_TEST_OPENS"))
        .set("spark.executor.extraClassPath", sys.env("HA_TEST_CLASSES"))
        .set("spark.scheduler.barrier.maxConcurrentTasksCheck.interval", "2s")
    }
    val creds = new Properties
    creds.setProperty("user", sys.env("HA_DB_USER"))
    creds.setProperty("password", Files.readString(Paths.get(sys.env("HA_DB_PASSWORD_FILE"))).trim)
    val key = KeyRef.admit(sys.env("HA_KEY_FILE"))
    def store(id: String) = new RunStore(sys.env("HA_JDBC_URL"), id, creds)
    val spark = SparkSession.builder.config(conf).getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    val pool = Executors.newFixedThreadPool(width)
    try {
      val driver = ProcessHandle.current().pid()
      val pids = if (distributed) {
        val workers = sc.parallelize(1 to 2, 2).barrier().mapPartitions { _ =>
          require(!sys.env.contains("CELEBORN_RETAINED_KEY_FILE") && !sys.env.contains("HA_DB_PASSWORD_FILE"))
          Iterator.single((SparkEnv.get.executorId, ProcessHandle.current().pid()))
        }.collect()
        require(workers.map(_._1).distinct.length == 2 && workers.map(_._2).distinct.length == 2)
        require(workers.forall(_._2 != driver))
        workers.map(_._2).toVector
      } else Vector.empty[Long]
      println(s"ENGINE driver=$driver executors=${pids.mkString(",")}")
      def cpu(pid: Long): Long = ProcessHandle.of(pid).get().info().totalCpuDuration().get().toMillis
      def rss(pid: Long): Long = Files.readAllLines(Paths.get(s"/proc/$pid/status")).asScala
        .find(_.startsWith("VmRSS:")).get.trim.split("\\s+")(1).toLong
      spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sales")
      val variants = phases.split(",").toVector
      val services = (0 until width).map { tenant =>
        val name = table(tenant)
        if (!spark.catalog.tableExists(name)) {
          spark.sql(s"""CREATE TABLE $name (id BIGINT, k BIGINT) USING iceberg
            TBLPROPERTIES ('read.split.target-size'='4194304', 'write.distribution-mode'='none')""")
          spark.range(0L, total, 1L, 8).selectExpr(s"id + ${4096L * tenant} AS id",
            "id % 4096 AS k").writeTo(name).append()
        }
        variants.map { arm =>
          val policies = options ++ Map("requireProtection" -> (arm == "retained").toString,
            "icebergReadTables" -> name, "ordinaryAdaptiveFanout" -> (arm == "optimized").toString)
          arm -> new SqlOperations(spark, store, key, dir, "matched", policies)
        }.toMap
      }
      if (distributed && variants.contains("optimized")) {
        val id = OperationId("tenant0", "reader", UUID.randomUUID())
        try {
          services(0)("optimized").stream(id, query(1), StreamMode.Ordinary)(_ => ())
          sys.error("Cross-tenant table access unexpectedly succeeded")
        } catch {
          case e: IllegalArgumentException if e.getMessage.contains("Input not authorized") =>
            println("Cross-tenant table access denied")
        }
      }
      val rng = new Random(seed.toLong)
      val seen = new java.util.concurrent.ConcurrentHashMap[String, java.lang.Boolean]()
      def wave(arm: String, iteration: Int): Unit = {
        val retained = arm == "retained"
        val barrier = new CyclicBarrier(width)
        val handle = UUID.randomUUID()
        val phasesBefore = RecoveryMetrics.nanos
        val tx = RecoveryMetrics.journalCalls.sum()
        val early = RecoveryMetrics.earlyRegistrations.sum()
        val produced = RecoveryMetrics.producedMaps.sum()
        val elected = RecoveryMetrics.electedMaps.sum()
        val routes = RecoveryMetrics.taskRoutes.sum()
        val reused = RecoveryMetrics.restoredMaps.sum()
        val before = threads.getTotalStartedThreadCount
        val driverCpu = cpu(driver)
        val executorCpu = pids.map(cpu).sum
        val start = System.nanoTime()
        val work = (0 until width).map { tenant =>
          pool.submit(new Callable[(Double, Double, Vector[Array[Byte]], SparkPlan)] {
            override def call(): (Double, Double, Vector[Array[Byte]], SparkPlan) = {
              val id = OperationId(s"tenant$tenant", "reader", handle)
              val pages = Vector.newBuilder[Array[Byte]]
              var plan: SparkPlan = null
              var first = 0L
              barrier.await(60, TimeUnit.SECONDS)
              val begin = System.nanoTime()
              val result = services(tenant)(arm).streamObserved(id, query(tenant),
                if (retained) StreamMode.ShuffleOnly else StreamMode.Ordinary, p => plan = p) { page =>
                if (first == 0L) first = System.nanoTime()
                pages += page.ipc
              }
              val elapsed = System.nanoTime() - begin
              require(result.rows == 4096 && first >= begin && plan != null)
              (elapsed / 1e6, (first - begin) / 1e6, pages.result(), plan)
            }
          })
        }.map(_.get(120, TimeUnit.SECONDS))
        val wall = (System.nanoTime() - start) / 1e6
        val cpuDriver = cpu(driver) - driverCpu
        val cpuExecutor = pids.map(cpu).sum - executorCpu
        val started = threads.getTotalStartedThreadCount - before
        val phaseMs = RecoveryMetrics.nanos.map { case (name, ns) =>
          name -> ((ns - phasesBefore(name)) / 1e6 / width)
        }
        val calls = RecoveryMetrics.journalCalls.sum() - tx
        val registrations = RecoveryMetrics.earlyRegistrations.sum() - early
        val maps = RecoveryMetrics.producedMaps.sum() - produced
        require(RecoveryMetrics.restoredMaps.sum() == reused)
        require(RecoveryMetrics.electedMaps.sum() - elected == maps, "Missing scheduler election")
        require(RecoveryMetrics.taskRoutes.sum() - routes == (if (retained && distributed) width else 0),
          "Unexpected task route count")
        work.zipWithIndex.foreach { case ((_, _, pages, plan), tenant) =>
          val tree = plan.treeString.split("== Initial Plan ==")(0)
          if (seen.putIfAbsent(arm, true) == null) println(s"MATCHED_PLAN $arm " + tree.replace('\n', ' ').take(1800))
          require(tree.contains("CometIcebergNativeScan"), tree)
          val partitions = if (arm == "ordinary") 8 else 1
          require(tree.contains(s", $partitions)") && tree.contains("hashpartitioning("), tree)
          if (retained) require(tree.contains("RetainedFinalAggregate") && tree.contains("SingleReducerExchange"), tree)
          else require(tree.contains("CometNativeShuffle") && !tree.contains("SingleReducerExchange"), tree)
          val keys = new java.util.BitSet(4096)
          pages.foreach { ipc =>
            val (rows, _) = ArrowConverters.fromBatchWithSchemaIterator(Iterator.single(ipc), null)
            rows.foreach { row =>
              val k = row.getLong(0)
              val n = (total - 1 - k) / 4096 + 1
              require(k >= 0 && k < 4096 && !keys.get(k.toInt))
              keys.set(k.toInt)
              require(row.getLong(2) == n && row.getLong(1) == n * (k + tenant * 4096L) + n * (n - 1) / 2 * 4096)
            }
          }
          require(keys.cardinality() == 4096)
        }
        if (retained) require(calls == 5L * width && registrations == width && maps >= width,
          s"transactions=$calls early=$registrations maps=$maps")
        else require(calls == 0 && registrations == 0 && maps == 0)
        println("WAVE " + Codec.encode(Map[String, Any]("arm" -> arm, "round" -> iteration,
          "elapsed_ms" -> work.map(_._1), "first_ms" -> work.map(_._2), "wall_ms" -> wall,
          "driver_cpu_ms" -> cpuDriver, "executor_cpu_ms" -> cpuExecutor,
          "driver_rss_kib" -> rss(driver), "executor_rss_kib" -> pids.map(rss).sum,
          "threads" -> started, "transactions" -> calls, "maps" -> maps, "phase_ms" -> phaseMs)))
      }
      for (iteration <- -warmups.toInt until trials.toInt) {
        rng.shuffle(variants).foreach(arm => wave(arm, iteration))
      }
      // Run last so no timed cohort sees a different snapshot. A failed
      // callback leaves all maps sealed and no successful publication.
      if (phases == "retained") {
        val service = services(0)("retained")
        val id = OperationId("tenant0", "reader", UUID.randomUUID())
        val interrupted = new IllegalStateException("consumer disconnected")
        try {
          service.stream(id, query(0), StreamMode.ShuffleOnly)(_ => throw interrupted)
          sys.error("Expected interrupted delivery")
        } catch { case e: IllegalStateException if e eq interrupted => () }
        spark.sql(s"INSERT INTO ${table(0)} VALUES (12345, 10000)")
        require(spark.table(table(0)).count() == total + 1)
        val before = RecoveryMetrics.producedMaps.sum()
        val hits = RecoveryMetrics.restoredMaps.sum()
        val result = service.streamObserved(id, query(0), StreamMode.ShuffleOnly, plan => {
          val executed = plan.treeString.split("== Initial Plan ==")(0)
          require(executed.contains("RetainedInput") && executed.contains("RetainedFinalAggregate") &&
            !executed.contains("CometIcebergNativeScan") && !executed.contains("BatchScan"), executed)
        })(_ => ())
        val reused = RecoveryMetrics.restoredMaps.sum() - hits
        require(result.rows == 4096 && reused > 0 && before == RecoveryMetrics.producedMaps.sum())
        println(s"ICEBERG RETRY PASSED reused=$reused produced=0")
      }
      if (distributed) {
        val counts = sc.parallelize(1 to 2, 2).barrier().mapPartitions { _ =>
          require(Endpoint.idleClients <= 8)
          val until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
          while (Endpoint.activeClients != 0 && System.nanoTime() < until) Thread.sleep(100)
          Iterator.single((ProcessHandle.current().pid(), Endpoint.activeClients))
        }.collect()
        require(counts.map(_._1).toSet == pids.toSet && counts.forall(_._2 == 0),
          "Executor replacement or stale retained clients")
      }
      // The manager must not wait for its own RPC thread during shutdown.
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
      def stuck = Thread.getAllStackTraces.asScala.count { case (_, frames) =>
        frames.exists(f => f.getClassName.endsWith("LifecycleManager") && f.getMethodName == "onStop")
      }
      while (stuck > 0 && System.nanoTime() < deadline) Thread.sleep(100)
      require(stuck == 0, "LifecycleManager shutdown did not drain")
      println("MATCHED PASSED")
    } finally {
      pool.shutdownNow()
      spark.stop()
    }
  }
}
