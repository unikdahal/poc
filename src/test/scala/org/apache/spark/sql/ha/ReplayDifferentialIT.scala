package org.apache.spark.sql.ha

import java.util.UUID
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Compare exact typed bags against Spark without the extension. Then repeat
  * each protected plan in a new session, with new expression and execution IDs. */
object ReplayDifferentialIT {
  private def checkFingerprint(session: SparkSession): Unit = {
    import org.apache.spark.sql.catalyst.expressions.{Attribute, Literal}
    import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
    import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
    import org.apache.spark.sql.execution.FileSourceScanExec
    import org.apache.spark.sql.execution.aggregate.HashAggregateExec
    import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec

    def exchange(expr: String): ShuffleExchangeExec = {
      val plan = session.sql(s"SELECT k, $expr, count(*) FROM src GROUP BY k").queryExecution.sparkPlan
      val partial = plan.collectFirst {
        case a: HashAggregateExec if a.aggregateExpressions.forall(_.mode == Partial) => a
      }.get
      val scan = partial.collectFirst { case f: FileSourceScanExec => f }.get
      val hash = HashPartitioning(partial.groupingExpressions.map(_.toAttribute), 1)
      ShuffleExchangeExec(hash, partial.copy(child = scan))
    }
    def digest(e: ShuffleExchangeExec) = TerminalFingerprint("result", "same-replay", e)
    val original = exchange("sum(id)")
    val expected = digest(original).get
    require(digest(exchange("sum(id)")).contains(expected))
    require(!digest(exchange("min(id)")).contains(expected))
    require(!TerminalFingerprint("result", "other-replay", original).contains(expected))
    val agg = original.child.asInstanceOf[HashAggregateExec]
    val scan = agg.child.asInstanceOf[FileSourceScanExec]
    val key = scan.output.find(_.name == "k").get
    val id = scan.output.find(_.name == "id").get
    require(key.dataType == id.dataType)
    val rebound = agg.aggregateExpressions.map(_.transform {
      case a: Attribute if a.exprId == id.exprId => key
    }.asInstanceOf[org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression])
    val changed = original.copy(child = agg.copy(aggregateExpressions = rebound))
    require(digest(changed).exists(_ != expected))
    require(digest(original.copy(child = agg.copy(resultExpressions = agg.resultExpressions.reverse)))
      .exists(_ != expected))
    require(digest(original.copy(child = agg.copy(child =
      scan.copy(dataFilters = Seq(Literal(true)))))).isEmpty)
    require(digest(original.copy(outputPartitioning = HashPartitioning(Seq(key), 2))).isEmpty)
    require(digest(exchange("sum(id + 1)")).isEmpty)
    println("Terminal aggregate binding and fingerprint fallback checks passed")
  }

  def main(args: Array[String]): Unit = {
    val Array(port, root) = args
    val rng = new scala.util.Random(358L)
    val random = Vector.fill(12) {
      val m = rng.nextInt(30) + 2
      val n = rng.nextInt(19) + 1
      s"""SELECT pmod(id, $m) k, SUM(id * $n) total, COUNT(*) n FROM src
        WHERE id % $n <> 0 GROUP BY pmod(id, $m)"""
    }
    val queries = random ++ Vector(
      "SELECT k, sum(id), count(k) FROM src GROUP BY k",
      "SELECT DISTINCT k FROM src ORDER BY k",
      "SELECT a.k, sum(a.id) FROM src a JOIN src b ON a.id=b.id GROUP BY a.k",
      "SELECT k, max(id) FROM src WHERE id IN (SELECT id FROM src WHERE k=1) GROUP BY k",
      "WITH x AS (SELECT k, id FROM src WHERE k IS NOT NULL) SELECT k,min(id) FROM x GROUP BY k",
      "SELECT k,count(*) FROM src WHERE id < 0 GROUP BY k")
    def create(ha: Boolean): SparkSession = {
      val b = SparkSession.builder().master("local[2]").appName("replay-diff")
        .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", root + "/warehouse")
        .config("spark.celeborn.master.endpoints", "127.0.0.1:" + port)
        .config("spark.celeborn.client.shuffle.compression.codec", "NONE")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.localShuffleReader.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      if (ha) b.withExtensions(RecoverySQL.install)
      val session = b.getOrCreate()
      session.sparkContext.setLogLevel("WARN")
      session
    }
    val path = root + "/differential"
    def read(session: SparkSession): Unit =
      session.read.parquet(path).createOrReplaceTempView("src")
    def result(df: DataFrame) = (df.schema.json, df.collect().toVector.map(_.toString).sorted)
    val stock = create(ha = false)
    val expected = try {
      stock.range(0, 1000, 1, 4).selectExpr("id",
        "if(id % 5 = 0, cast(null as bigint), id % 17) AS k").write.parquet(path)
      read(stock)
      checkFingerprint(stock)
      queries.map(q => result(stock.sql(q)))
    } finally stock.stop()
    val spark = create(ha = true)
    val key = KeyRef.admit(sys.env("HA_KEY_FILE"))
    try {
      queries.zip(expected).zipWithIndex.foreach { case ((q, baseline), i) =>
        val db = new RunStore(s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1", "diff")
        try { (1 to 2).foreach { attempt =>
          val session = spark.newSession()
          read(session)
          val owner = db.admit(Digest(q), 60000, 2).get
          val remote = new DriverShuffle(db.status.application, owner.term, spark.sparkContext.getConf, key)
          try {
            val actual = RecoverySQL.execute(session, q, "result", Set("src"), remote, db, owner,
              Map("rangeMaps" -> "2"), required = false)(result)
            require(actual == baseline, s"Differential mismatch at case $i, attempt $attempt")
            if (attempt == 1) db.retry(owner)
            else {
              if (db.history.head.produced > 0) require(db.history.last.reused > 0 &&
                db.history.last.produced == 0, s"Did not restore case $i")
              db.publish(owner, "result", "verified", last = true)
            }
          } finally remote.close()
        } } finally db.close()
      }
      println(s"DIFFERENTIAL PASSED queries=${queries.size} seed=358 attempts=2")
    } finally spark.stop()
  }
}
