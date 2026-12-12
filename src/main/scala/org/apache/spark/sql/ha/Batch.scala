package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.Properties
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

private[ha] case class Output(path: String, schema: String, term: Long, manifest: String = "")

private[ha] final class Batch(config: String, val id: String) {
  val options: Map[String, String] = {
    val reader = Files.newBufferedReader(Paths.get(config))
    val p = new Properties()
    try p.load(reader) finally reader.close()
    p.stringPropertyNames().asScala.map(k => k -> p.getProperty(k)).toMap
  }
  val production: Boolean = options.getOrElse("mode", "production") match {
    case "production" => true
    case "local" => false
    case _ => throw new IllegalArgumentException("Unknown deployment mode")
  }

  private def mountedText(path: String): String =
    new String(Files.readAllBytes(Paths.get(path)), java.nio.charset.StandardCharsets.UTF_8).stripLineEnd

  private val credentials = new Properties()
  sys.env.get("HA_DB_USER").foreach(credentials.setProperty("user", _))
  sys.env.get("HA_DB_PASSWORD_FILE").map(mountedText)
    .orElse(sys.env.get("HA_DB_PASSWORD")).foreach(credentials.setProperty("password", _))
  require(!production || sys.env("HA_JDBC_URL").startsWith("jdbc:postgresql:"),
    "A production run requires PostgreSQL")
  private val localFile = sys.env.get("HA_KEY_FILE").orElse(options.get("keyFile"))
  val key: KeyRef = KeyRef.admit(localFile.getOrElse(
    throw new IllegalArgumentException("Mount HA_KEY_FILE at the same absolute path on every node")))
  val db = new RunStore(sys.env("HA_JDBC_URL"), id, credentials)
  val hash: String = Digest(Codec.encode(("batch-ha-v3/3.5.8/1.2.0/0.7.0",
    key.fingerprint, options.toSeq.sorted, Distribution.identity)))
  val steps: Seq[String] = options("steps").split(",").map(_.trim).toVector
  val requireProtection: Set[String] = options.get("requireProtection").toSeq
    .flatMap(_.split(",")).map(_.trim).toSet
  require(requireProtection.subsetOf(steps.toSet), "Unknown requireProtection step")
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
  val checkpoints: String = options.getOrElse("checkpointRoot", root + "/_checkpoints").stripSuffix("/")
  require(new Path(checkpoints).isAbsolute && checkpoints != root)
  val packBytes: Long = options.getOrElse("checkpointPackMiB", "128").toLong * 1024L * 1024L
  require(packBytes >= 1024 * 1024 && packBytes <= 1024L * 1024 * 1024 * 4)
  val maxAttempts: Int = options.getOrElse("maxAttempts", "3").toInt
  val leaseMs: Long = seconds("leaseSeconds", 30)
  private def seconds(name: String, default: Long): Long = {
    val n = options.getOrElse(name, default.toString).toLong
    require(n >= 1 && n <= 365L * 86400L, s"Invalid $name")
    n * 1000L
  }
  val limits = Deadlines(seconds("launchTimeoutSeconds", 180), seconds("heartbeatTimeoutSeconds", 60),
    seconds("progressTimeoutSeconds", 1800), seconds("attemptTimeoutSeconds", 86400))
  val retention = seconds("retentionSeconds", 86400)
  val strict: Boolean = options.getOrElse("strict", "true").toBoolean
  val rangeMaps: Int = options.getOrElse("rangeMaps", "256").toInt
  require(maxAttempts >= 1 && maxAttempts <= 100 && leaseMs >= 3000 && leaseMs <= 600000 && rangeMaps >= 0)
  require(limits.heartbeat >= 4000 && (!production || leaseMs >= 20000))
  require(!production || retention >= 3600000L, "Keep checkpoints for at least an hour in production")
  require(!production || options.get("sharedFileSystem").contains("true") ||
    Seq(root, checkpoints).forall(_.startsWith("hdfs://")),
    "Use HDFS or explicitly attest a shared, strongly consistent POSIX mount")
  Storage.validatePaths(inputs.values.toSeq, root, checkpoints)
  def sparkConf: SparkConf = {
    val conf = new SparkConf(false).setAll(options.filter(_._1.startsWith("spark.")))
    require(conf.contains("spark.master") && conf.contains("spark.celeborn.master.endpoints"))
    if (production) {
      val secret = mountedText(sys.env("HA_SPARK_SECRET_FILE"))
      require(secret.length >= 32 && !secret.contains("\n"), "Supply a dedicated Spark authentication secret")
      conf.set("spark.authenticate", "true").set("spark.authenticate.secret", secret)
        .set("spark.network.crypto.enabled", "true")
        .set("spark.network.crypto.saslFallback", "false")
        .set("spark.io.encryption.enabled", "true")
        .set("spark.ui.enabled", "false")
    }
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
      .set("spark.sql.sources.commitProtocolClass",
        "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol")
      .set("spark.sql.parquet.output.committer.class",
        "org.apache.parquet.hadoop.ParquetOutputCommitter")
      .set("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "true")
      .set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1")
      .set("spark.celeborn.client.shuffle.compression.codec", "NONE")
      .set("spark.sql.adaptive.localShuffleReader.enabled", "false")
      .set("spark.sql.adaptive.skewJoin.enabled", "false")
      .set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "false")
      .set("spark.sql.optimizer.dynamicPartitionPruning.enabled", "false")
      .set("spark.sql.files.ignoreMissingFiles", "false")
      .set("spark.sql.files.ignoreCorruptFiles", "false")
      .setIfMissing("spark.sql.session.timeZone", "UTC")
    require(conf.get("spark.master").startsWith("spark://") ||
      conf.get("spark.master").startsWith("local"), "Use Spark standalone client mode or a local cluster")
    val ce = SparkUtils.fromSparkConf(conf)
    require(!ce.clientShuffleIntegrityCheckEnabled,
      "The retained reader uses its own end-to-end proofs and cannot call a previous manager")
    conf
  }
}

/** A replacement can consume the archive without contacting the old manager. Never
  * open a writer session (or wait for a Celeborn master) for an all-hit plan. */
private[ha] final class DriverShuffle(val run: String, term: Long, conf: SparkConf, key: KeyRef) {
  val app = s"${run}t$term"
  private var manager: Option[LifecycleManager] = None

  def writer(): Endpoint = synchronized {
    if (manager.isEmpty) manager = Some(new LifecycleManager(app, SparkUtils.fromSparkConf(conf)))
    reader()
  }

  def reader(): Endpoint = synchronized {
    manager match {
      case None => Endpoint(app, "", 0, "", "", key)
      case Some(lm) =>
        val user = lm.getUserIdentifier
        Endpoint(app, lm.getHost, lm.getPort, user.tenantId, user.name, key)
    }
  }
  def close(): Unit = synchronized { manager.foreach(_.stop()) }
}

object Driver {
  def main(args: Array[String]): Unit = {
    val batch = new Batch(args(1), args(0))
    val owner = Owner(args(2).toLong, sys.env("HA_OWNER"))
    batch.db.verify(batch.hash)
    val conf = batch.sparkConf
    val spark = SparkSession.builder().config(conf).getOrCreate()
    val health = new DriverHealth(batch, owner, spark.sparkContext)
    val shuffle = new DriverShuffle(batch.db.status.application, owner.term, conf, batch.key)
    try {
      require(spark.version == "3.5.8" &&
        spark.sparkContext.getConf.get("spark.comet.version") == "1.2.0")
      println(s"HA DRIVER Spark=${spark.version} Comet=1.2.0 term=${owner.term}")
      execute(batch, owner, shuffle, spark)
    } finally {
      health.close()
      try spark.stop() finally try shuffle.close() finally batch.db.close()
    }
  }

  private def execute(batch: Batch, owner: Owner, shuffle: DriverShuffle, spark: SparkSession): Unit = {
    val db = batch.db
    val hadoop = spark.sparkContext.hadoopConfiguration
    // Input directories must be immutable snapshots. Recheck file identity without opening
    // data pages on restart. Reuse the admitted schema to avoid Parquet inference jobs.
    batch.inputs.foreach { case (name, path) =>
      db.record(owner, s"snapshot/$name", Storage.manifest(path, hadoop))
      val schema = db.read(s"schema/$name").getOrElse {
        val json = spark.read.parquet(path).schema.json
        db.record(owner, s"schema/$name", json)
        json
      }
      spark.read.schema(DataType.fromJson(schema).asInstanceOf[StructType])
        .parquet(path).createOrReplaceTempView(name)
    }

    batch.steps.zipWithIndex.foreach { case (step, index) =>
      val journal = new OutputJournal(db, owner, step, s"${batch.root}/${shuffle.run}",
        hadoop, index == batch.steps.length - 1)
      val result = db.read(s"output/$step") match {
        case Some(data) =>
          val published = Codec.decode(data, classOf[Output])
          require(Storage.manifest(published.path, hadoop) == published.manifest,
            s"Committed output for $step has changed")
          println(s"HA SKIP step=$step")
          published
        case None => journal.adopt().getOrElse {
          val query = batch.options(s"sql.$step")
          val parser = spark.sessionState.sqlParser
          // parsePlan checks for trailing statements. Only execute the query grammar.
          parser.parsePlan(query)
          val parsed = parser.parseQuery(query)
          validateInputs(parsed, batch.inputs.keySet ++ batch.steps.take(index))
          val data = Dataset.ofRows(spark, parsed)
          checkDeterminism(data.queryExecution.analyzed)
          val recovery = new Recovery(step, shuffle, db, owner, batch.rangeMaps, batch.strict,
            s"${batch.checkpoints}/${shuffle.run}", batch.packBytes)
          Recovery.active = Some(recovery)
          try {
            val output = journal.intent(data.schema.json)
            val plan = data.queryExecution.executedPlan
            recovery.pinRoots(plan, batch.requireProtection.contains(step))
            if (!batch.production) println(s"HA PLAN step=$step\n${plan.treeString}")
            // A DataFrameWriter can independently re-plan a SELECT. Bind the output
            // to the exact query execution admitted above, including its AQE context.
            org.apache.spark.sql.execution.SQLExecution.withNewExecutionId(
              data.queryExecution, Some(s"ha-$step")) {
              spark.internalCreateDataFrame(data.queryExecution.toRdd, data.schema)
                .write.mode("errorifexists").parquet(output.path)
            }
            journal.complete(output)
          } catch {
            case NonFatal(e) => recovery.invalidate(e); throw e
          } finally Recovery.active = None
        }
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
