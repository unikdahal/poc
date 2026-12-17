package org.apache.spark.sql.ha

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.JavaConverters._
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerDriverAccumUpdates, SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}

/** Exercise Spark 3.5's physical skew and DPP rules on the row fallback. The
  * benchmark separately verifies that Comet fused plans stay native. */
object PlannerRecoveryIT {
  def main(args: Array[String]): Unit = {
    val Array(master, root) = args
    val spark = SparkSession.builder().master("local[2]").appName("ha-aqe")
      .withExtensions(RecoverySQL.install)
      .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", root + "/warehouse")
      .config("spark.celeborn.master.endpoints", "127.0.0.1:" + master)
      .config("spark.celeborn.client.shuffle.compression.codec", "NONE")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1.5")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1024")
      .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "8192")
      .config("spark.sql.adaptive.forceOptimizeSkewedJoin", "true")
      .config("spark.sql.adaptive.localShuffleReader.enabled", "false")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
      .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
      .config("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "false")
      .config("spark.sql.shuffle.partitions", "8").config("spark.sql.files.maxPartitionBytes", "4194304")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    val plans = new ConcurrentLinkedQueue[String]()
    val counters = scala.collection.concurrent.TrieMap.empty[Long, String]
    val values = scala.collection.concurrent.TrieMap.empty[Long, Long]
    def remember(info: SparkPlanInfo): Unit = {
      info.metrics.foreach(m => counters.put(m.accumulatorId, m.name))
      info.children.foreach(remember)
    }
    sc.addSparkListener(new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case e: SparkListenerSQLExecutionStart =>
          remember(e.sparkPlanInfo)
          plans.add(e.physicalPlanDescription)
        case e: SparkListenerSQLAdaptiveExecutionUpdate =>
          remember(e.sparkPlanInfo)
          plans.add(e.physicalPlanDescription)
        case e: SparkListenerDriverAccumUpdates => values ++= e.accumUpdates
        case _ => ()
      }
    })
    val key = KeyRef.admit(sys.env("HA_KEY_FILE"))
    def exercise(sql: String, expected: Long, evidence: String): Unit = {
      val db = new RunStore(s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1", "planner")
      db.init(Digest(sql))
      sc.listenerBus.waitUntilEmpty(20000)
      plans.clear()
      try {
        (1 to 2).foreach { term =>
          counters.clear()
          values.clear()
          val owner = db.claim(120000, 2).get
          val shuffle = new DriverShuffle(db.status.application, owner.term, sc.getConf, key)
          try {
            val value = RecoverySQL.execute(spark, sql, "result", Set("facts", "dim", "skewed"),
              shuffle, db, owner, Map("rangeMaps" -> "1"), root, required = false) { df =>
              df.collect().head.getLong(0)
            }
            require(value == expected, s"Expected $expected, received $value")
            sc.listenerBus.waitUntilEmpty(20000)
            val metric = if (term == 1) "HA maps produced" else "HA maps reused"
            require(counters.exists { case (id, name) =>
              name == metric && values.getOrElse(id, 0L) > 0L
            }, s"SQL event log missing $metric: ${counters.filter(_._2.startsWith("HA "))} / $values")
            if (term == 1) {
              val plan = plans.asScala.mkString("\n")
              require(plan.toLowerCase(java.util.Locale.ROOT).contains(evidence), plan.takeRight(9000))
              db.retry(owner)
            } else {
              val last = db.history.last
              require(last.reused > 0 && last.produced == 0, last.toString)
              db.publish(owner, "result", value.toString, last = true)
            }
          } finally shuffle.close()
        }
      } finally db.close()
      println(s"VERIFIED $evidence")
    }
    try {
      spark.range(0, 80000, 1, 8)
        .selectExpr("id", "if(id % 10 = 0, id % 101, 0L) AS k")
        .write.parquet(root + "/skewed")
      spark.range(0, 101, 1, 2).selectExpr("id AS k", "id % 5 AS region").write.parquet(root + "/dim")
      spark.range(0, 10000, 1, 2).selectExpr("id", "id % 10 AS k")
        .write.partitionBy("k").parquet(root + "/facts")
      Seq("skewed", "dim", "facts").foreach { name =>
        spark.read.parquet(root + "/" + name).createOrReplaceTempView(name)
      }
      exercise("SELECT /*+ MERGE(s, d) */ sum(s.id) FROM skewed s JOIN dim d ON s.k=d.k",
        80000L * 79999 / 2, "arguments: skewed")
      exercise("SELECT /*+ BROADCAST(d) */ sum(f.id) FROM facts f JOIN dim d ON f.k=d.k WHERE d.region=1",
        (0L until 10000).filter(_ % 5 == 1).sum, "dynamicpruningexpression")
    } finally spark.stop()
  }
}
