package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.Properties
import scala.collection.JavaConverters._

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkConf
import org.apache.spark.shuffle.celeborn.SparkUtils
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.celeborn.client.LifecycleManager

private[ha] case class Output(path: String, schema: String, term: Long, manifest: String = "")

private[ha] final class Batch(config: String, val id: String) {
  val options: Map[String, String] = {
    val reader = Files.newBufferedReader(Paths.get(config))
    val p = new Properties()
    try p.load(reader) finally reader.close()
    val settings = p.stringPropertyNames().asScala.map(k => k -> p.getProperty(k)).toMap
    Batch.queries(settings)
  }
  val kubernetes: Boolean = options.get("spark.master").exists(_.startsWith("k8s://"))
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
  val hash: String = Digest(Codec.encode(("batch-ha-v5/3.5.8/c0ed423ffd07b9965703b1af94740c71b31dab10/1d79f64de4ca4aa78b6e590f370ba6b5a710f9dc",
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
  val icebergOutput = options.get("icebergOutput")
  require(icebergOutput.isEmpty || steps.size == 1, "An Iceberg append accepts one SELECT")
  val root: String = options.getOrElse("output", {
    require(icebergOutput.isDefined, "Specify output or icebergOutput")
    options("checkpointRoot").stripSuffix("/") + "/_reserved"
  }).stripSuffix("/")
  require(new Path(root).isAbsolute, "The output root must be absolute")
  require(inputs.values.forall(p => new Path(p).isAbsolute && !p.exists("*?{}[]".contains(_))),
    "Inputs must be absolute snapshot paths without globs")
  val checkpoints: String = options.getOrElse("checkpointRoot", root + "/_checkpoints").stripSuffix("/")
  require(new Path(checkpoints).isAbsolute && checkpoints != root)
  private val policy = RecoveryPolicy(options)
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
  val retained: Boolean = options.getOrElse("shuffleStorage", "archive") match {
    case "archive" | "hybrid" => false
    case "celeborn" =>
      require(!production || seconds("celebornRetentionSeconds", 1) >
        leaseMs + limits.launch + limits.heartbeat +
          (if (kubernetes) 300000L + seconds("podSchedulingSeconds", 300) else 0L),
        "Attest the Celeborn application timeout covers lease, launch and heartbeat deadlines")
      true
    case _ => throw new IllegalArgumentException("Expected shuffleStorage=archive, hybrid or celeborn")
  }
  require(maxAttempts >= 1 && maxAttempts <= 100 && leaseMs >= 3000 && leaseMs <= 600000)
  require(limits.heartbeat >= 4000 && (!production || leaseMs >= 20000))
  require(!production || retention >= 3600000L, "Keep checkpoints for at least an hour in production")
  require(!production || options.get("sharedFileSystem").contains("true") ||
    (Seq("hdfs://", "s3a://").exists(root.startsWith) && Seq("hdfs://", "s3a://").exists(checkpoints.startsWith)),
    "Use HDFS or explicitly attest a shared, strongly consistent POSIX mount")
  Storage.validatePaths(inputs.values.toSeq, root, checkpoints)
  S3.validate(root, options, production)
  S3.validate(checkpoints, options, production)
  val db = new RunStore(sys.env("HA_JDBC_URL"), id, credentials)

  def sparkConf: SparkConf = {
    val conf = new SparkConf(false).setAll(options.filter(_._1.startsWith("spark.")))
    require(conf.contains("spark.master") && conf.contains("spark.celeborn.master.endpoints"))
    if (production) {
      val secret = mountedText(sys.env("HA_SPARK_SECRET_FILE"))
      require(secret.length >= 32 && !secret.contains("\n"), "Supply a dedicated Spark authentication secret")
      if (!kubernetes) conf.set("spark.authenticate.secret", secret)
      conf.set("spark.authenticate", "true")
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
      .set("spark.comet.nativeLoadRequired", "true")
      .set("spark.comet.exec.enabled", "true")
      .set("spark.comet.shuffle.enabled", "false")
      .set("spark.memory.offHeap.enabled", "true")
      .setIfMissing("spark.memory.offHeap.size", "256m")
      .setIfMissing("spark.speculation", "false")
      .set("spark.sql.sources.commitProtocolClass",
        "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol")
      .set("spark.sql.parquet.output.committer.class",
        "org.apache.parquet.hadoop.ParquetOutputCommitter")
      .set("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "true")
      .set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1")
      .set("spark.celeborn.client.shuffle.compression.codec", "NONE")
      .set("spark.sql.adaptive.localShuffleReader.enabled", "false")
      .setIfMissing("spark.sql.adaptive.skewJoin.enabled", "true")
      .set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "false")
      .setIfMissing("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
      .set("spark.sql.files.ignoreMissingFiles", "false")
      .set("spark.sql.files.ignoreCorruptFiles", "false")
      .setIfMissing("spark.sql.session.timeZone", "UTC")
    require(conf.get("spark.master").startsWith("spark://") ||
      kubernetes || conf.get("spark.master").startsWith("local"),
      "Use Kubernetes or Spark standalone client mode in production")
    if (requireProtection.nonEmpty) {
      conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    }
    if (root.startsWith("s3a://")) S3.output(conf, root)
    IcebergSnapshots.configure(conf, options)
    if (kubernetes) KubernetesDriver.configure(conf)
    if (retained) conf.set("spark.celeborn.client.application.unregister.enabled", "false")
    val ce = Batch.shuffleSettings(conf, retained)
    require(!ce.clientShuffleIntegrityCheckEnabled,
      "The retained reader uses its own end-to-end proofs and cannot call a previous manager")
    conf
  }
}

private[ha] object Batch {
  // mapperEnd polls until all pushes are acknowledged. On fast workers the
  // upstream 50 ms poll can exceed the entire map's compute time. Preserve
  // site overrides (including the legacy key), limits and acknowledgement rules.
  def clientSettings(conf: SparkConf): org.apache.celeborn.common.CelebornConf = {
    val ce = SparkUtils.fromSparkConf(conf)
    val interval = "celeborn.client.push.limit.inFlight.sleepInterval"
    if (!ce.contains(interval)) ce.set(interval, "1ms")
    require(ce.clientPushLimitInFlightSleepDeltaMs > 0 &&
      ce.clientPushLimitInFlightSleepDeltaMs <= ce.clientPushLimitInFlightTimeoutMs,
      "Invalid Celeborn push polling interval")
    ce
  }

  /** The pinned manager cannot transfer an application secret between terms.
    * A remote cluster must never silently fall back to anonymous retained reads.
    * Only Spark's in-process and local-cluster test masters can use that mode. */
  def shuffleSettings(conf: SparkConf, retained: Boolean): org.apache.celeborn.common.CelebornConf = {
    val ce = clientSettings(conf)
    val master = conf.get("spark.master")
    val local = master == "local" || master.startsWith("local[") || master.startsWith("local-cluster[")
    require(local || ce.authEnabledOnClient,
      "Distributed recovery requires an authenticated Celeborn deployment and spark.celeborn.auth.enabled=true")
    require(!retained || (local && !ce.applicationUnregisterEnabled && !ce.authEnabledOnClient),
      "Retained-only shuffle is restricted to isolated local recovery tests")
    ce
  }

  def queries(settings: Map[String, String]): Map[String, String] = {
    require(Seq("steps", "sql", "sqlFile").count(settings.contains) == 1,
      "Supply exactly one of sql, sqlFile or steps")
    if (settings.contains("steps")) return settings
    require(!settings.keys.exists(_.startsWith("sql.")), "Do not mix named and unnamed SQL")
    val query = settings.getOrElse("sql", {
      val path = Paths.get(settings("sqlFile"))
      require(path.isAbsolute, "Mount sqlFile at an absolute path")
      Files.readString(path)
    })
    require(query.trim.nonEmpty, "Empty SQL query")
    val normalized = settings - "sql" ++ Map("steps" -> "result", "sql.result" -> query)
    settings.get("requireProtection") match {
      case Some("true") => normalized.updated("requireProtection", "result")
      case Some("false") => normalized - "requireProtection"
      case _ => normalized
    }
  }
}

/** A replacement can consume the archive without contacting the old manager. Never
  * open a writer session (or wait for a Celeborn master) for an all-hit plan. */
private[ha] final class DriverShuffle(val run: String, term: Long, conf: SparkConf, key: KeyRef,
    val retained: Boolean = false) {
  // Only the fenced database allocator assigns IDs inside a shared run namespace.
  val app = if (retained) run else s"${run}t$term"
  private var manager: Option[LifecycleManager] = None
  private var spill: Option[ArchiveSpill] = None

  private var closed = false
  private def endpoint(lm: LifecycleManager): Endpoint = {
    val user = lm.getUserIdentifier
    Endpoint(app, lm.getHost, lm.getPort, user.tenantId, user.name, key)
  }

  def writer(): Endpoint = synchronized {
    require(!closed, "Closed shuffle manager")
    if (manager.isEmpty) {
      val settings = Batch.shuffleSettings(conf, retained)
      manager = Some(new LifecycleManager(app, settings))
    }
    endpoint(manager.get)
  }

  def deferred(): (Endpoint, Option[SpillTicket]) = synchronized {
    require(!closed && !retained)
    if (manager.isDefined) reader() -> None
    else {
      if (spill.isEmpty) spill = Some(new ArchiveSpill(() => writer()))
      reader() -> spill.map(_.handle)
    }
  }

  def reader(): Endpoint = synchronized {
    require(!closed, "Closed shuffle manager")
    // All ranges may have been sealed by the prior term. A retained-only read
    // still needs a live client, even if no producer ever calls writer().
    if (retained) writer()
    else manager.map(endpoint).getOrElse(Endpoint(app, "", 0, "", "", key))
  }

  def close(): Unit = synchronized {
    closed = true
    try spill.foreach(_.close()) finally {
      spill = None
      closeManager()
    }
  }

  private def closeManager(): Unit = {
    manager.foreach { lm =>
      try Endpoint.release(endpoint(lm))
      finally { manager = None; lm.stop() }
    }
  }
}

object Driver {
  def main(args: Array[String]): Unit = {
    val batch = new Batch(args(1), args(0))
    val owner = Owner(args(2).toLong, sys.env("HA_OWNER"))
    try run(batch, owner) finally batch.db.close()
  }

  private[ha] def run(batch: Batch, owner: Owner): Unit = {
    batch.db.verify(batch.hash)
    val conf = batch.sparkConf
    val spark = SparkSession.builder().config(conf).getOrCreate()
    val health = new DriverHealth(batch, owner, spark.sparkContext)
    val shuffle = new DriverShuffle(batch.db.status.application, owner.term, conf, batch.key, batch.retained)
    try {
      require(spark.version == "3.5.8" &&
        spark.sparkContext.getConf.get("spark.comet.version") == "1.2.0")
      println(s"HA DRIVER Spark=${spark.version} Comet=1.2.0 term=${owner.term}")
      execute(batch, owner, shuffle, spark)
    } finally {
      health.close()
      try shuffle.close() finally spark.stop()
    }
  }

  private def execute(batch: Batch, owner: Owner, shuffle: DriverShuffle, spark: SparkSession): Unit = {
    val db = batch.db
    val hadoop = spark.sparkContext.hadoopConfiguration
    val sink = batch.icebergOutput.map(name =>
      new IcebergAppend(spark, db, owner, name, batch.steps.head, batch.options))
    val decision = sink.flatMap(_.recover())
    if (decision.isDefined) {
      sink.get.publish(decision.get)
      return
    }
    if (batch.options.get("shuffleStorage").contains("celeborn")) shuffle.writer()
    // Input directories must be immutable snapshots. Recheck file identity without opening
    // data pages on restart. Reuse the admitted schema to avoid Parquet inference jobs.
    batch.inputs.foreach { case (name, path) =>
      db.record(owner, s"snapshot/$name", Storage.manifest(path, hadoop))
      val savedSchema = if (owner.term == 1) None else db.read(s"schema/$name")
      val schema = savedSchema.getOrElse {
        val json = spark.read.parquet(path).schema.json
        db.record(owner, s"schema/$name", json)
        json
      }
      spark.read.schema(DataType.fromJson(schema).asInstanceOf[StructType])
        .parquet(path).createOrReplaceTempView(name)
    }

    if (sink.isDefined) {
      val step = batch.steps.head
      val intent = RecoverySQL.execute(spark, batch.options(s"sql.$step"), step,
        batch.inputs.keySet, shuffle, db, owner, batch.options, batch.checkpoints,
        batch.requireProtection.contains(step), writer = true)(sink.get.stage)
      sink.get.publish(intent)
      return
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
          RecoverySQL.execute(spark, batch.options(s"sql.$step"), step,
            batch.inputs.keySet ++ batch.steps.take(index), shuffle, db, owner,
            batch.options, batch.checkpoints, batch.requireProtection.contains(step), writer = true) { data =>
            val output = journal.intent(data.schema.json)
            data.write.mode("errorifexists").parquet(output.path)
            journal.complete(output)
          }
        }
      }
      if (index < batch.steps.length - 1) {
        spark.read.schema(DataType.fromJson(result.schema).asInstanceOf[StructType])
          .parquet(result.path).createOrReplaceTempView(step)
      }
    }
  }

  private[ha] def validateInputs(plan: LogicalPlan, allowed: Set[String]): Unit =
    Replay.checkInputs(plan, allowed)

  private[ha] def checkDeterminism(plan: LogicalPlan): Unit = Replay.checkAnalyzed(plan)
}
