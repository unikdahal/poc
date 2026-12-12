package org.apache.spark.sql.ha

import java.io.File
import java.nio.file.{Files, Paths}
import java.util.Properties
import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkConf
import org.apache.spark.shuffle.celeborn.SparkUtils
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedRelation, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan}
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.celeborn.client.LifecycleManager

private[ha] case class Output(path: String, schema: String, term: Long)

private[ha] final class Batch(config: String, val id: String) {
  val options: Map[String, String] = {
    val reader = Files.newBufferedReader(Paths.get(config))
    val p = new Properties()
    try p.load(reader) finally reader.close()
    p.stringPropertyNames().asScala.map(k => k -> p.getProperty(k)).toMap
  }
  private val credentials = new Properties()
  sys.env.get("HA_DB_USER").foreach(credentials.setProperty("user", _))
  sys.env.get("HA_DB_PASSWORD").foreach(credentials.setProperty("password", _))
  val db = new RunStore(sys.env("HA_JDBC_URL"), id, credentials)
  val hash: String = Digest(Codec.encode(("batch-ha-v2/3.5.8/1.2.0/0.7.0", options.toSeq.sorted)))
  val steps: Seq[String] = options("steps").split(",").map(_.trim).toVector
  val inputs: Map[String, String] = options.collect {
    case (name, path) if name.startsWith("input.") => name.stripPrefix("input.") -> path
  }
  private val names = steps ++ inputs.keys
  require(steps.nonEmpty && names.forall(_.matches("[a-z][a-z0-9_]{0,63}")) &&
    names.distinct.size == names.size && steps.forall(s => options.contains(s"sql.$s")),
    "Supply distinct lowercase input and step names and one SELECT per step")
  val root: String = options("output").stripSuffix("/")
  require(new Path(root).isAbsolute, "The output root must be absolute")
  require(inputs.values.forall(p => new Path(p).isAbsolute && !p.exists("*?{}[]".contains(_))),
    "Inputs must be absolute snapshot paths without globs")
  val maxAttempts: Int = options.getOrElse("maxAttempts", "3").toInt
  val leaseMs: Long = options.getOrElse("leaseSeconds", "30").toLong * 1000L
  val timeout: Long = options.getOrElse("attemptTimeoutSeconds", "86400").toLong
  val strict: Boolean = options.getOrElse("strict", "true").toBoolean
  val rangeMaps: Int = options.getOrElse("rangeMaps", "0").toInt
  require(maxAttempts > 0 && leaseMs >= 3000 && timeout > 0 && rangeMaps >= 0)
  def sparkConf: SparkConf = {
    val conf = new SparkConf(false).setAll(options.filter(_._1.startsWith("spark.")))
    require(conf.contains("spark.master") && conf.contains("spark.celeborn.master.endpoints"))
    conf.setAppName("batch-ha-" + id)
      .set("spark.plugins", "org.apache.spark.CometPlugin")
      .set("spark.sql.extensions", classOf[HAExtensions].getName + ",org.apache.comet.CometSparkSessionExtensions")
      .set("spark.shuffle.manager", "org.apache.spark.sql.comet.execution.shuffle.CometCelebornShuffleManager")
      .set("spark.comet.enabled", "true")
      .set("spark.comet.exec.enabled", "true")
      .set("spark.comet.shuffle.enabled", "false")
      .set("spark.memory.offHeap.enabled", "true")
      .setIfMissing("spark.memory.offHeap.size", "256m")
      .set("spark.speculation", "false")
      .set("spark.sql.adaptive.localShuffleReader.enabled", "false")
      .set("spark.sql.adaptive.skewJoin.enabled", "false")
      .set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "false")
      .set("spark.sql.optimizer.dynamicPartitionPruning.enabled", "false")
      .set("spark.sql.files.ignoreMissingFiles", "false")
      .set("spark.sql.files.ignoreCorruptFiles", "false")
      .setIfMissing("spark.sql.session.timeZone", "UTC")
    val ce = SparkUtils.fromSparkConf(conf)
    require(!ce.authEnabledOnClient && !conf.getBoolean("spark.io.encryption.enabled", false),
      "This retained reader requires a trusted isolated, unencrypted Celeborn deployment")
    require(!ce.clientShuffleIntegrityCheckEnabled,
      "The retained reader uses its own end-to-end proofs and cannot call a previous manager")
    conf
  }
}

object Supervisor {
  def main(args: Array[String]): Unit = {
    require(args.length == 3, "Usage: bin/ha run|status|cancel|allow-replay RUN_ID JOB.properties")
    val batch = new Batch(args(2), args(1))
    val db = batch.db
    if (args(0) != "run") db.verify(batch.hash)
    args(0) match {
      case "run" =>
        db.init(batch.hash)
        supervise(batch, args(2))
      case "cancel" => db.cancel()
      case "allow-replay" =>
        db.allowReplay()
        supervise(batch, args(2))
      case "status" => ()
      case _ => throw new IllegalArgumentException("Unknown command")
    }
    val status = db.status
    println(s"HA RUN id=${batch.id} state=${status.state} term=${status.term}")
    batch.steps.foreach { step =>
      db.read(s"output/$step").foreach(value => println(s"HA OUTPUT $step $value"))
    }
    if (Set("run", "allow-replay")(args(0)) && status.state != "SUCCEEDED") sys.exit(1)
  }

  private def supervise(batch: Batch, config: String): Unit = {
    val db = batch.db
    val ce = SparkUtils.fromSparkConf(batch.sparkConf)
    // A stale supervisor stopping must never unregister a successor's application.
    ce.set("celeborn.client.application.unregister.enabled", "false")
    lazy val lm = new LifecycleManager(db.status.application, ce)
    var manager: Option[LifecycleManager] = None
    try {
      while (Set("READY", "RUNNING").contains(db.status.state)) {
        db.claim(batch.leaseMs, batch.maxAttempts) match {
          case None => if (db.status.state == "RUNNING") Thread.sleep(batch.leaseMs / 5)
          case Some(owner) =>
            manager = Some(lm)
            val user = lm.getUserIdentifier
            val remote = Endpoint(lm.appUniqueId, lm.getHost, lm.getPort, user.tenantId, user.name)
            val child = new ProcessBuilder(new File(sys.props("java.home"), "bin/java").getPath,
              "@" + sys.props("ha.java.options"), "-Xmx" + batch.options.getOrElse("spark.driver.memory", "1g"),
              "-cp", sys.props("java.class.path"), classOf[Batch].getPackage.getName + ".Driver",
              batch.id, config, owner.term.toString, Codec.encode(remote))
            child.environment().put("HA_OWNER", owner.token)
            db.renew(owner, batch.leaseMs)
            val process = child.inheritIO().start()
            println(s"HA START term=${owner.term} pid=${process.pid()}")
            val start = System.nanoTime()
            try {
              while (!process.waitFor(batch.leaseMs / 4, TimeUnit.MILLISECONDS)) {
                db.renew(owner, batch.leaseMs)
                if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(batch.timeout))
                  process.destroyForcibly()
              }
              if (db.status.state == "RUNNING") db.retry(owner)
            } catch {
              case _: Fenced =>
                if (db.status.state == "SUCCEEDED") process.waitFor(15, TimeUnit.SECONDS)
            } finally {
              if (process.isAlive) process.destroyForcibly()
            }
        }
      }
    } finally manager.foreach(_.stop())
  }
}

object Driver {
  def main(args: Array[String]): Unit = {
    val batch = new Batch(args(1), args(0))
    val owner = Owner(args(2).toLong, sys.env("HA_OWNER"))
    val remote = Codec.decode(args(3), classOf[Endpoint])
    batch.db.verify(batch.hash)
    val spark = SparkSession.builder().config(batch.sparkConf).getOrCreate()
    try {
      require(spark.version == "3.5.8" &&
        spark.sparkContext.getConf.get("spark.comet.version") == "1.2.0")
      println(s"HA DRIVER Spark=${spark.version} Comet=1.2.0 term=${owner.term}")
      execute(batch, owner, remote, spark)
    } finally spark.stop()
  }

  private def execute(batch: Batch, owner: Owner, remote: Endpoint, spark: SparkSession): Unit = {
    val db = batch.db
    val hadoop = spark.sparkContext.hadoopConfiguration
    // Input directories must be immutable snapshots. Recheck file identity without opening
    // data pages on restart. Reuse the admitted schema to avoid Parquet inference jobs.
    batch.inputs.foreach { case (name, path) =>
      val p = new Path(path)
      val files = p.getFileSystem(hadoop).listFiles(p, true)
      val inventory = Vector.newBuilder[(String, Long, Long)]
      while (files.hasNext) {
        val f = files.next()
        inventory += ((f.getPath.toString, f.getLen, f.getModificationTime))
      }
      db.record(owner, s"snapshot/$name", Digest(Codec.encode(inventory.result().sorted)))
      val schema = db.read(s"schema/$name").getOrElse {
        val json = spark.read.parquet(path).schema.json
        db.record(owner, s"schema/$name", json)
        json
      }
      spark.read.schema(DataType.fromJson(schema).asInstanceOf[StructType])
        .parquet(path).createOrReplaceTempView(name)
    }

    batch.steps.zipWithIndex.foreach { case (step, index) =>
      val result = db.read(s"output/$step") match {
        case Some(data) =>
          println(s"HA SKIP step=$step")
          Codec.decode(data, classOf[Output])
        case None =>
          val query = batch.options(s"sql.$step")
          val parser = spark.sessionState.sqlParser
          // parsePlan checks for trailing statements. Only execute the query grammar.
          parser.parsePlan(query)
          val parsed = parser.parseQuery(query)
          validateInputs(parsed, batch.inputs.keySet ++ batch.steps.take(index))
          val data = Dataset.ofRows(spark, parsed)
          checkDeterminism(data.queryExecution.analyzed)
          val recovery = new Recovery(step, remote, db, owner, batch.rangeMaps, batch.strict)
          Recovery.active = Some(recovery)
          try {
            val output = Output(s"${batch.root}/${db.status.application}/$step/${owner.term}",
              data.schema.json, owner.term)
            val plan = data.queryExecution.executedPlan
            recovery.pinRoots(plan)
            println(s"HA PLAN step=$step\n${plan.treeString}")
            data.write.mode("errorifexists").parquet(output.path)
            db.publish(owner, step, Codec.encode(output), index == batch.steps.length - 1)
            println(s"HA COMMIT step=$step term=${owner.term}")
            output
          } catch {
            case NonFatal(e) => recovery.invalidate(e); throw e
          } finally Recovery.active = None
      }
      if (index < batch.steps.length - 1) {
        spark.read.schema(DataType.fromJson(result.schema).asInstanceOf[StructType])
          .parquet(result.path).createOrReplaceTempView(step)
      }
    }
  }

  private[ha] def validateInputs(plan: LogicalPlan, allowed: Set[String]): Unit = {
    plan.foreach { p =>
      require(!p.isInstanceOf[Command] && p.subqueries.isEmpty,
        "Only batch queries without nested subqueries are supported")
      p match {
        case r: UnresolvedRelation =>
          require(r.multipartIdentifier.size == 1 && allowed(r.multipartIdentifier.head),
            "Use registered immutable inputs or previously published steps")
        case f: UnresolvedTableValuedFunction =>
          require(f.name == Seq("range"), "Only range is supported as a table function")
        case _ =>
      }
    }
  }

  private[ha] def checkDeterminism(plan: LogicalPlan): Unit = {
    val unstable = Set("current_timestamp", "now", "current_date", "localtimestamp",
      "current_user", "session_user", "user", "current_database", "current_catalog")
    plan.foreach { p =>
      require(p.expressions.forall(e => e.deterministic && !e.exists(x => unstable(x.prettyName))),
        "Pin volatile expressions to constants before submitting a recoverable batch")
    }
  }
}
