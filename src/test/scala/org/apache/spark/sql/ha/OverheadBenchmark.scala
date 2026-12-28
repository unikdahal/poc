package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.{Properties, UUID}
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}
import scala.collection.JavaConverters._

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

/** Time planning through collect, including lease/store setup and manager shutdown.
  * All modes consume the same files. There is no warm result or retained run reuse. */
object OverheadBenchmark {
  def main(args: Array[String]): Unit = {
    val Array(mode, master, directory, count, warmups, repeats) = args
    val ordinary = mode == "ordinary"
    val stock = mode == "stock" || mode.endsWith("-tuned") || ordinary
    val paired = mode == "paired"
    val shared = mode == "concurrent" || paired
    val rows = count.toLong
    val extensions = (if (stock && !ordinary) "" else classOf[HAExtensions].getName + ",") +
      "org.apache.comet.CometSparkSessionExtensions"
    val conf = new SparkConf(false).setMaster("local[2]").setAppName("ha-benchmark-" + mode)
      .set("spark.sql.extensions", extensions)
      .set("spark.plugins", "org.apache.spark.CometPlugin")
      .set("spark.shuffle.manager", "org.apache.spark.sql.comet.execution.shuffle.CometCelebornShuffleManager")
      .set("spark.celeborn.master.endpoints", "127.0.0.1:" + master)
      .set("spark.celeborn.client.shuffle.compression.codec", "NONE")
      .set("spark.celeborn.client.application.unregister.enabled", (stock || shared).toString)
      .set("spark.comet.enabled", "true").set("spark.comet.exec.enabled", "true")
      .set("spark.comet.nativeLoadRequired", "true")
      .set("spark.comet.shuffle.mode", "native").set("spark.comet.shuffle.enabled", (stock || shared).toString)
      .set("spark.memory.offHeap.enabled", "true").set("spark.memory.offHeap.size", "512m")
      .set("spark.sql.shuffle.partitions", "8").set("spark.sql.files.maxPartitionBytes", "4194304")
      .set("spark.sql.adaptive.localShuffleReader.enabled", "false").set("spark.ui.enabled", "false")
      .set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "false")
      .set("spark.sql.warehouse.dir", directory + "/warehouse")
    if (mode.endsWith("-tuned") || ordinary || shared)
      conf.set("spark.celeborn.client.push.limit.inFlight.sleepInterval", "1ms")
    if (sys.env.contains("CELEBORN_RETAINED_KEY_FILE"))
      conf.set("spark.celeborn.auth.enabled", "true")
    val spark = SparkSession.builder().config(conf).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val key = KeyRef.admit(sys.env("HA_KEY_FILE"))
    val url = sys.env("HA_JDBC_URL")
    val creds = new Properties
    sys.env.get("HA_DB_USER").foreach { user =>
      creds.setProperty("user", user)
      creds.setProperty("password", Files.readString(Paths.get(sys.env("HA_DB_PASSWORD_FILE"))).trim)
    }
    val path = directory + "/input"
    val sql = "SELECT k, sum(id), count(*) FROM bench GROUP BY k"
    val cpu = java.lang.management.ManagementFactory.getOperatingSystemMXBean
      .asInstanceOf[com.sun.management.OperatingSystemMXBean]
    val protectedSession = if (paired) spark.newSession() else spark
    val threadStats = java.lang.management.ManagementFactory.getThreadMXBean
    val explained = scala.collection.mutable.Set.empty[Boolean]
    def measured(restore: Boolean = false, control: Boolean = stock): Unit = {
      val threadsBefore = threadStats.getTotalStartedThreadCount
      var observed: org.apache.spark.sql.DataFrame = null
      val before = RecoveryMetrics.nanos
      val calls = RecoveryMetrics.journalCalls.sum()
      val produced = RecoveryMetrics.producedMaps.sum()
      val registrations = RecoveryMetrics.earlyRegistrations.sum()
      var start = System.nanoTime()
      var cpuStart = cpu.getProcessCpuTime
      var setup = 0.0
      var maps = 0L
      var reused = 0L
      val result = if (control) {
        val df = RecoveryMetrics.timed("planning")(spark.sql(sql))
        val out = RecoveryMetrics.timed("collect")(df.collect())
        observed = df
        val tree = df.queryExecution.executedPlan.treeString
        require(tree.contains("CometNativeScan") && tree.contains("CometNativeShuffle"), tree)
        require(!tree.contains("ProtectedExchange") && !tree.contains("SingleReducerExchange") && RecoveryMetrics.journalCalls.sum() == calls &&
          RecoveryMetrics.producedMaps.sum() == produced)
        out
      } else {
        val db = new RunStore(url, UUID.randomUUID().toString, creds)
        try {
          def execute(publish: Boolean): Array[org.apache.spark.sql.Row] = {
            val owner = db.admit(Digest(sql), 120000, 2).get
            val remote = new DriverShuffle(db.applicationId, owner.term, conf, key)
            try {
              db.record(owner, "snapshot/bench", Storage.manifest(path, spark.sparkContext.hadoopConfiguration))
              RecoverySQL.execute(protectedSession, sql, "result", Set("bench"), remote, db, owner,
                Map("shuffleStorage" -> "celeborn"), required = true) { frame =>
                val out = RecoveryMetrics.timed("collect")(frame.collect())
                observed = frame
                if (publish) RecoveryMetrics.timed("publish") {
                  db.publish(owner, "summary", Codec.digest(out.map(_.toString).sorted), last = true)
                }
                else db.retry(owner, "benchmark_before_publication")
                out
              }
            } finally RecoveryMetrics.timed("teardown")(remote.close())
          }
          if (!restore) execute(publish = true)
          else {
            val original = execute(publish = false)
            setup = (System.nanoTime() - start) / 1e6
            start = System.nanoTime()
            cpuStart = cpu.getProcessCpuTime
            val restored = execute(publish = true)
            val history = db.history
            maps = history.head.produced
            reused = history.last.reused
            require(maps > 0 && maps == reused && history.last.produced == 0)
            require(original.map(_.toString).sorted.sameElements(restored.map(_.toString).sorted))
            restored
          }
        } finally db.close()
      }
      val elapsed = (System.nanoTime() - start) / 1000000.0
      val cpuMillis = (cpu.getProcessCpuTime - cpuStart) / 1e6
      if (!restore) {
        val phases = RecoveryMetrics.nanos.map { case (k, v) => k -> ((v - before(k)) / 1e6) }
        println("PHASES " + Codec.encode(phases ++ Map(
          "threads_started" -> (threadStats.getTotalStartedThreadCount - threadsBefore).toDouble,
          "early_registrations" -> (RecoveryMetrics.earlyRegistrations.sum() - registrations).toDouble,
          "transactions" -> (RecoveryMetrics.journalCalls.sum() - calls).toDouble)))
        if (paired && explained.add(control)) {
          val label = if (control) "off" else "retained"
          val plan = observed.queryExecution.executedPlan.treeString.split("\n")
            .takeWhile(!_.contains("== Initial Plan ==")).map(_.take(180)).mkString(" | ")
          println(s"EXECUTED_PLAN $label $plan")
          if (!control) require(plan.contains("RetainedFinalAggregate"),
            s"Retained grouped merge left native execution: $plan")
        }
        if (!control) {
          require(RecoveryMetrics.producedMaps.sum() > produced, "Fresh query did not produce protected maps")
        }
      }
      require(result.length == 4096 && result.map(_.getLong(0)).distinct.length == 4096)
      result.foreach { row =>
        val k = row.getLong(0)
        val n = (rows - 1 - k) / 4096 + 1
        require(row.getLong(2) == n && row.getLong(1) == n * k + n * (n - 1) / 2 * 4096)
      }
      if (restore) {
        if (rows == 1000000L && repeats.toInt >= 20) {
          val executed = observed.queryExecution.executedPlan.treeString.split("\n")
            .takeWhile(!_.contains("== Initial Plan ==")).mkString(" ")
          require(executed.contains("RetainedFinalAggregate") && executed.contains("RetainedInput") &&
            !executed.contains("CometNativeScan") && !executed.contains("FileScan"), executed)
        }
        println(f"RETRY $mode $elapsed%.3f $setup%.3f $maps%d $reused%d")
      }
      else if (paired) {
        val label = if (control) "off" else "retained"
        println(f"PAIR $label $elapsed%.3f $cpuMillis%.3f")
      } else println(f"BENCH $mode $elapsed%.3f $cpuMillis%.3f")
    }
    // Keep adversarial and fallback cases outside the latency samples. Use
    // the same data across the unscoped session and both retained owners.
    def verifyMerges(): Unit = {
      val mixed = directory + "/nullable"
      spark.range(0, 16384, 1, 8).selectExpr(
        "if(id % 23 = 0, null, id % 17) AS k",
        "if(id % 17 = 0, null, 8192 - id) AS v").write.parquet(mixed)
      spark.read.parquet(mixed).createOrReplaceTempView("mixed")
      val query = "SELECT k, sum(v) s, min(v) lo, max(v) hi, count(v) n, count(*) m FROM mixed GROUP BY k"
      def bag(frame: org.apache.spark.sql.DataFrame) =
        (frame.schema.json, frame.collect().map(_.toString).sorted.toVector)
      val expected = bag(spark.sql(query))
      for ((size, direct) <- Seq((true, true), (false, true), (true, false))) {
        val session = spark.newSession()
        session.conf.set("spark.comet.shuffle.enabled", false)
        session.conf.set("spark.sql.ha.retained.adaptiveFanout.enabled", size)
        session.conf.set("spark.comet.shuffle.directRead.enabled", direct)
        session.read.parquet(mixed).createOrReplaceTempView("mixed")
        val db = new RunStore(url, UUID.randomUUID().toString, creds)
        try {
          (1 to 2).foreach { attempt =>
            val owner = db.admit(Digest(query), 120000, 2).get
            val remote = new DriverShuffle(db.applicationId, owner.term, conf, key)
            try {
              RecoverySQL.execute(session, query, "result", Set("mixed"), remote, db, owner,
                Map("rangeMaps" -> "2"), required = true) { data =>
                require(bag(data) == expected, s"Nullable merge failed: $size $direct $attempt")
                val plan = data.queryExecution.executedPlan.treeString.split("\n")
                  .takeWhile(!_.contains("== Initial Plan ==")).mkString(" ")
                require(plan.contains("SingleReducerExchange") == size, plan)
                if (attempt == 1 || size) require(plan.contains("RetainedFinalAggregate") == direct, plan)
                require(!plan.contains("!RetainedFinalAggregate"), plan)
                if (attempt == 2) {
                  require(plan.contains("RetainedInput") && !plan.contains("CometNativeScan") &&
                    !plan.contains("FileScan"), plan)
                }
              }
              if (attempt == 1) db.retry(owner)
              else db.publish(owner, "summary", "verified", last = true)
            } finally remote.close()
          }
          val history = db.history
          require(history.head.produced == 8 && history.last.reused == 8 && history.last.produced == 0)
        } finally db.close()
      }
      println("RETAINED MERGE DIFFERENTIAL PASSED")
    }

    try {
      if (!Files.exists(Paths.get(path))) spark.range(0, rows, 1, 8)
        .selectExpr("id", "id % 4096 AS k").write.parquet(path)
      spark.read.parquet(path).createOrReplaceTempView("bench")
      if (paired) {
        // Compare two pre-bound sessions on one already running engine.
        // Alternate order to limit drift and exercise cross-query isolation.
        protectedSession.conf.set("spark.comet.shuffle.enabled", false)
        protectedSession.read.parquet(path).createOrReplaceTempView("bench")
        for (n <- 0 until warmups.toInt + repeats.toInt) {
          measured(control = n % 2 == 0)
          measured(control = n % 2 != 0)
          require(spark.conf.get("spark.comet.shuffle.enabled") == "true")
          require(QueryScopes.current(spark).isEmpty && QueryScopes.current(protectedSession).isEmpty)
        }
      } else if (mode == "concurrent") {
        val ops = new SqlOperations(spark, id => new RunStore(url, id, creds), key, directory,
          "benchmark", Map("celebornRetentionSeconds" -> "600", "rangeMaps" -> "2",
            "input.bench" -> path, "requireProtection" -> "true"))
        val handle = UUID.randomUUID()
        val pool = Executors.newFixedThreadPool(3)
        val barrier = new CyclicBarrier(3)
        val unscoped = pool.submit(new Callable[Unit] {
          def call(): Unit = {
            barrier.await(30, TimeUnit.SECONDS)
            val data = spark.sql(sql)
            val result = data.collect()
            val tree = data.queryExecution.executedPlan.treeString
            require(tree.contains("CometNativeShuffle") && !tree.contains("ProtectedExchange") && !tree.contains("SingleReducerExchange"), tree)
            require(result.length == 4096 && result.map(_.getLong(1)).sum == rows * (rows - 1) / 2)
          }
        })
        try {
          (0 to 1).map { i =>
            pool.submit(new Callable[Unit] {
              def call(): Unit = {
                val id = OperationId("tenant" + i, "alice", handle)
                barrier.await(30, TimeUnit.SECONDS)
                val result = ops.execute(id, sql.replace("sum(id)", s"sum(id) + $i AS s") + " ORDER BY k DESC")
                val records = result.pages.indices.flatMap(index => ops.rows(id, index))
                require(records.map(_.getLong(0)) == (4095L to 0L by -1L))
                require(records.map(_.getLong(1)).sum == rows * (rows - 1) / 2 + 4096 * i)
              }
            })
          }.foreach(_.get(180, TimeUnit.SECONDS))
          unscoped.get(180, TimeUnit.SECONDS)
          require(spark.conf.get("spark.comet.shuffle.enabled") == "true")
        } finally pool.shutdownNow()
        val broadcast = OperationId("tenant0", "alice", UUID.randomUUID())
        val result = ops.execute(broadcast,
          "SELECT /*+ BROADCAST(b) */ count(*) AS n FROM bench a " +
          "JOIN (SELECT k FROM bench WHERE id < 3) b ON a.k = b.k")
        require(result.rows == 1 && ops.rows(broadcast, 0).head.getLong(0) ==
          3L * (rows / 4096) + math.min(3L, rows % 4096))
        verifyMerges()
        println("CONCURRENT PASSED")
      } else {
        (1 to warmups.toInt + repeats.toInt).foreach(_ => measured())
        if (!stock && repeats.toInt >= 5) {
          (1 to 5).foreach(_ => measured(restore = true))
        }
        val status = Paths.get("/proc/self/status")
        if (Files.isRegularFile(status)) Files.readAllLines(status).asScala
          .find(_.startsWith("VmHWM:")).foreach(value => println("PEAK " + value))
      }
    } finally spark.stop()
  }
}
