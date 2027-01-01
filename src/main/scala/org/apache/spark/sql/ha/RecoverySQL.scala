package org.apache.spark.sql.ha

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.util.control.NonFatal

import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.catalyst.analysis.CTESubstitution
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.SQLExecution

/** An opaque capability travels with Spark's execution properties into AQE. The
  * plan captures the capability at planning time. Never infer ownership from
  * the latest query, a shared thread, a Spark job name or a tenant-supplied ID. */
private[ha] object QueryScopes {
  private val property = "spark.ha.execution.scope"
  private val live = new ConcurrentHashMap[String, (SparkSession, Recovery)]()

  def current(spark: SparkSession): Option[(String, Recovery)] =
    Option(spark.sparkContext.getLocalProperty(property)).flatMap { token =>
      Option(live.get(token)).collect { case (session, recovery) if session eq spark =>
        token -> recovery
      }
    }

  def resolve(token: String): Recovery = Option(live.get(token)).map(_._2)
    .getOrElse(throw new IllegalStateException("Recovery scope closed before execution"))

  def within[A](spark: SparkSession, recovery: Recovery)(body: => A): A = {
    val token = UUID.randomUUID().toString
    val sc = spark.sparkContext
    val previous = sc.getLocalProperty(property)
    require(live.putIfAbsent(token, spark -> recovery) == null)
    sc.setLocalProperty(property, token)
    try spark.withActive(body)
    finally {
      sc.setLocalProperty(property, previous)
      live.remove(token)
      recovery.close()
    }
  }
}

/** Synchronous execution boundary for the batch runner and long-lived SQL engines.
  * Materialize inside consume. Returning a lazy Dataset would outlive its lease. */
object RecoverySQL {
  def install(extensions: org.apache.spark.sql.SparkSessionExtensions): Unit = {
    extensions.injectQueryStagePrepRule(s => new Protect(s))
    extensions.injectColumnar(s => new org.apache.spark.sql.execution.ColumnarRule {
      override def preColumnarTransitions = new Protect(s)
      override def postColumnarTransitions = new FinalizeRetained(s)
    })
  }

  private[ha] def execute[A](spark: SparkSession, query: String, step: String,
      inputs: Set[String], shuffle: DriverShuffle, db: RunStore, owner: Owner,
      options: Map[String, String], required: Boolean,
      prepareInputs: LogicalPlan => Unit = _ => (), writer: Boolean = false, usesRdd: Boolean = false)
      (consume: DataFrame => A): A = spark.withActive {
    val policy = RecoveryPolicy(options)
    // Start the authenticated handshake before resolving the session and
    // parsing the SQL. Optional first attempts stay lazy for cheap reads.
    if (required || owner.term > 1) shuffle.prepare()
    val (data, replay) = RecoveryMetrics.timed("planning") {
      Replay.checkText(query)
      val semantics = Replay.settings(spark)
      // The single-query entry point consumes the complete statement. Do not
      // parse it first as a command and throw that entire syntax tree away.
      val parsed = CTESubstitution(spark.sessionState.sqlParser.parseQuery(query))
      prepareInputs(parsed)
      Replay.checkParsed(parsed, spark, inputs)
      val bound = IcebergSnapshots.bind(parsed, spark, db, owner, step, options)
      Driver.validateInputs(bound, inputs)
      val data = Dataset.ofRows(spark, bound)
      Driver.checkDeterminism(data.queryExecution.analyzed)
      val replay = Replay.identity(spark, query, data.queryExecution.analyzed, inputs, options,
        required, semantics)
      // A replacement must verify semantics before physical planning can
      // consult a saved layout. A first owner never reads a previous layout.
      if (owner.term != 1 || !policy.strict) db.record(owner, s"replay/$step", replay)
      (data, replay)
    }
    val recovery = new Recovery(step, shuffle, db, owner, policy, required, replay)
    QueryScopes.within(spark, recovery) {
      try {
        val plan = RecoveryMetrics.timed("physical") {
          val executed = data.queryExecution.executedPlan
          recovery.pinRoots(executed, required)
          executed
        }
        if (options.get("mode").contains("local")) println(s"HA PLAN step=$step\n${plan.treeString}")
        // Dataset actions such as collect own their SQL event and execution ID.
        // Raw Arrow RDD jobs need one here. DataFrameWriter also needs an RDD
        // leaf so the write command cannot reoptimize the admitted input.
        if (!writer && !usesRdd) consume(data)
        else SQLExecution.withNewExecutionId(data.queryExecution, Some(s"ha-$step")) {
          if (writer) consume(spark.internalCreateDataFrame(data.queryExecution.toRdd, data.schema))
          else consume(data)
        }
      } catch {
        case NonFatal(e) => RunStore.preserve(e)(recovery.invalidate(e)); throw e
      }
    }
  }
}

private[ha] final case class RecoveryPolicy(options: Map[String, String]) {
  private def number(name: String, default: Int, min: Int, max: Int): Int = {
    val n = options.get(name).fold(default)(_.toInt)
    require(n >= min && n <= max, s"Invalid $name")
    n
  }
  val strict = options.getOrElse("strict", "true").toBoolean
  val width = number("rangeMaps", 256, 0, Int.MaxValue)
  val adaptive = options.getOrElse("adaptiveRanges", "false").toBoolean
  val concurrency = number("rangeConcurrency", 2, 1, 16)
  require(options.get("shuffleStorage").forall(_ == "celeborn"),
    "Only shuffleStorage=celeborn is supported")
  require(!Set("archiveConcurrency", "asyncCheckpoint", "checkpointPackMiB", "checkpointRoot")
    .exists(options.contains), "Remove obsolete shuffle checkpoint settings")
  val minBytes = number("checkpointMinMiB", 0, 0, Int.MaxValue) * 1024L * 1024
}
