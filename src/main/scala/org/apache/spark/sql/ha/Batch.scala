package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.Properties
import java.util.concurrent.{Callable, ExecutionException, FutureTask, SynchronousQueue, ThreadPoolExecutor, TimeUnit}
import scala.collection.JavaConverters._

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkConf
import org.apache.spark.shuffle.celeborn.SparkUtils
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.celeborn.client.LifecycleManager
import org.apache.celeborn.common.protocol.RetainedApplication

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
  val hash: String = Digest(Codec.encode(("retained-v1/3.5.8/c0ed423ffd07b9965703b1af94740c71b31dab10/f58c35c504b693f13c0825b9ad2c7fcaa9a10d19",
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
  require(icebergOutput.isDefined || options.contains("output"), "Specify output or icebergOutput")
  val root: String = options.getOrElse("output", "").stripSuffix("/")
  require(icebergOutput.isDefined || new Path(root).isAbsolute, "The output root must be absolute")
  require(inputs.values.forall(p => new Path(p).isAbsolute && !p.exists("*?{}[]".contains(_))),
    "Inputs must be absolute snapshot paths without globs")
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
  if (production) require(seconds("celebornRetentionSeconds", 1) >
    leaseMs + limits.launch + limits.heartbeat +
      (if (kubernetes) 300000L + seconds("podSchedulingSeconds", 300) else 0L),
    "Set celebornRetentionSeconds to the master timeout covering failover and scheduling")
  require(maxAttempts >= 1 && maxAttempts <= 100 && leaseMs >= 3000 && leaseMs <= 600000)
  require(limits.heartbeat >= 4000 && (!production || leaseMs >= 20000))
  require(!production || retention >= 3600000L, "Keep run metadata for at least an hour in production")
  if (icebergOutput.isEmpty) {
    require(!production || options.get("sharedFileSystem").contains("true") ||
      Seq("hdfs://", "s3a://").exists(root.startsWith),
      "Use HDFS, S3A or explicitly attest a shared, strongly consistent POSIX mount")
    Storage.validatePaths(inputs.values.toSeq, root)
    S3.validate(root, options, production)
  }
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
    val ce = Batch.shuffleSettings(conf)
    require(!production || ce.authEnabledOnClient, "Production requires authenticated Celeborn")
    conf
  }
}

private[ha] object Batch {
  // Mapper end wakes on the last push acknowledgement. Keep a bounded poll
  // for errors without callbacks and for backpressure while pushing.
  def clientSettings(conf: SparkConf): org.apache.celeborn.common.CelebornConf = {
    val ce = SparkUtils.fromSparkConf(conf)
    // Share only Netty outbound I/O loops. Channels and credentials remain per attempt.
    val loopsKey = "celeborn.client.io.shareEventLoops.enabled"
    if (!ce.contains(loopsKey)) ce.set(loopsKey, "true")
    // Reuse an idle listener exclusively. Each retained term brings its own
    // authenticated endpoint, manager state and SASL credential.
    val reuse = "celeborn.client.retained.reuseListener.enabled"
    if (!ce.contains(reuse)) ce.set(reuse, "true")
    // Only authenticated outbound-only environments qualify. The worker
    // pool never owns channels, operation credentials or pending RPCs.
    val rpc = "celeborn.client.retained.shareRpcWorkers.enabled"
    if (!ce.contains(rpc)) ce.set(rpc, "true")
    val interval = "celeborn.client.push.limit.inFlight.sleepInterval"
    if (!ce.contains(interval)) ce.set(interval, "1ms")
    // Each retained query has a private manager, service RPC environment and
    // per-executor client. The fork starts at least 16 dispatch loops per
    // environment by default. Leave room for endpoint verification plus two
    // or more request handlers, preserving explicit site and role overrides.
    val cores = Runtime.getRuntime.availableProcessors()
    val dispatch = "celeborn.rpc.dispatcher.threads"
    if (!ce.contains(dispatch) && !ce.contains("celeborn.rpc.dispatcher.numThreads")) {
      ce.set(dispatch, math.min(8, math.max(3, cores)).toString)
    }
    // Netty starts even unused event loops on shutdown. Private clients
    // should not each create eight data loops on a two-core executor or
    // a full host's worth of control loops on a shared driver.
    val loops = math.min(8, math.max(2, cores)).toString
    Seq("celeborn.data.io.threads", "celeborn.rpc.io.threads").foreach { setting =>
      if (!ce.contains(setting)) ce.set(setting, loops)
    }
    require(ce.clientPushLimitInFlightSleepDeltaMs > 0 &&
      ce.clientPushLimitInFlightSleepDeltaMs <= ce.clientPushLimitInFlightTimeoutMs,
      "Invalid Celeborn push polling interval")
    ce
  }

  def shuffleSettings(conf: SparkConf): org.apache.celeborn.common.CelebornConf = {
    require(!conf.contains("spark.executorEnv.CELEBORN_RETAINED_KEY_FILE") &&
      !conf.contains("spark.kubernetes.executor.secretKeyRef.CELEBORN_RETAINED_KEY_FILE"),
      "The retained authority key belongs only on trusted drivers and masters")
    val ce = clientSettings(conf)
    val master = conf.get("spark.master")
    val local = master == "local" || master.startsWith("local[") || master.startsWith("local-cluster[")
    require(local || ce.authEnabledOnClient, "Distributed recovery requires authenticated Celeborn")
    require(!ce.clientShuffleIntegrityCheckEnabled, "Recovery verifies its own frame and winner proofs")
    require(!Seq("directArchive", "inlineRead", "inlineArchiveBytes").exists(k =>
      conf.contains("spark.ha." + k)), "Remove obsolete archive shuffle settings")
    // Only the operation's private manager suppresses unregister. Leave the
    // parent Spark engine and its ordinary shuffles untouched.
    ce.set("celeborn.client.application.unregister.enabled", "false")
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

private[ha] object DriverShuffle {
  // No queuing behind blocked master requests. On saturation the first caller
  // that actually needs the endpoint initializes it synchronously.
  private val starters = new ThreadPoolExecutor(0, 8, 30L, TimeUnit.SECONDS,
    new SynchronousQueue[Runnable](), org.apache.spark.util.ThreadUtils.namedThreadFactory("ha-manager"),
    new ThreadPoolExecutor.DiscardPolicy)
}

/** Each authenticated attempt owns a separate Celeborn writer. The master's
  * heartbeat renews earlier terms of this same run, even on an all-hit retry. */
private[ha] final class DriverShuffle(val run: String, term: Long, conf: SparkConf, key: KeyRef,
    template: Option[org.apache.celeborn.common.CelebornConf] = None) {
  // SqlOperations already validated its engine configuration at construction.
  // Never share the mutable client configuration or its manager between terms.
  private val settings = template.fold(Batch.shuffleSettings(conf))(_.clone)
  private val secure = settings.authEnabledOnClient
  val app = if (secure) RetainedApplication.name(run, term) else run
  private var manager: Option[(LifecycleManager, Endpoint)] = None
  private var closed = false

  def admits(producer: String): Boolean =
    if (secure) RetainedApplication.canFetch(app, producer) else producer == run

  private val startup = new FutureTask[Endpoint](new Callable[Endpoint] {
    override def call(): Endpoint = RecoveryMetrics.timed("startup")(open())
  })

  private val scheduled = new java.util.concurrent.atomic.AtomicBoolean()
  def prepare(): Unit = if (secure && !startup.isDone && scheduled.compareAndSet(false, true)) {
    val loader = Thread.currentThread().getContextClassLoader
    DriverShuffle.starters.execute(new Runnable {
      override def run(): Unit = {
        val thread = Thread.currentThread()
        val previous = thread.getContextClassLoader
        try {
          thread.setContextClassLoader(loader)
          startup.run()
        } finally thread.setContextClassLoader(previous)
      }
    })
  }

  def writer(): Endpoint = {
    // FutureTask.run is atomic. An eager start and concurrent AQE producers
    // always join the same manager, including on authentication failure.
    startup.run()
    val ep = try startup.get() catch { case e: ExecutionException => throw e.getCause }
    synchronized { require(!closed, "Closed shuffle manager") }
    ep
  }

  private def open(): Endpoint = synchronized {
    require(!closed, "Closed shuffle manager")
    manager.getOrElse {
      val wrapped = if (secure) {
        val authority = KeyRef.admit(sys.env("CELEBORN_RETAINED_KEY_FILE"))
        require(authority.fingerprint != key.fingerprint, "Use separate authority and payload keys")
        key.wrap(app, RetainedApplication.password(app))
      } else ""
      val lm = RecoveryMetrics.timed("manager_init")(new LifecycleManager(app, settings))
      try {
        val user = lm.getUserIdentifier
        val elect = secure && conf.getBoolean("spark.ha.schedulerWinners.enabled", true)
        val current = lm -> Endpoint(app, lm.getHost, lm.getPort, user.tenantId, user.name, key, wrapped,
          elect, elect && conf.getBoolean("spark.ha.taskRoutes.enabled", true))
        if (secure) {
          Endpoint.install(current._2, lm.newRetainedDriverClient())
          try RecoveryMetrics.timed("initial_ack")(lm.acquireRetention()) catch {
            case t: Throwable => RunStore.preserve(t)(Endpoint.release(current._2)); throw t
          }
          println(s"HA RETAINED app=$app authenticated=true")
        }
        manager = Some(current)
        current
      } catch {
        case t: Throwable => RunStore.preserve(t)(lm.stop()); throw t
      }
    }._2
  }

  def elect(remote: Endpoint, id: Int, accepted: Array[Int]): Unit = synchronized {
    val (lm, endpoint) = manager.getOrElse(throw new IllegalStateException("No active shuffle owner"))
    require(!closed && endpoint == remote && endpoint.schedulerWinners, "Wrong election owner")
    lm.completeRetainedStage(id, accepted)
    RecoveryMetrics.electedMaps.add(accepted.length)
  }

  def close(): Unit = synchronized {
    closed = true
    manager.foreach { case (lm, ep) =>
      manager = None
      try Endpoint.release(ep) finally lm.stop()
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
    val shuffle = new DriverShuffle(batch.db.status.application, owner.term, conf, batch.key)
    try {
      // Resume retention while the replacement starts Spark. Catalog calls,
      // scheduling and executor startup can otherwise consume the entire gap.
      if (owner.term > 1 || batch.requireProtection.nonEmpty) shuffle.prepare()
      val spark = SparkSession.builder().config(conf).getOrCreate()
      try {
        val health = new DriverHealth(batch, owner, spark.sparkContext)
        try {
          require(spark.version == "3.5.8" &&
            spark.sparkContext.getConf.get("spark.comet.version") == "1.2.0")
          println(s"HA DRIVER Spark=${spark.version} Comet=1.2.0 term=${owner.term}")
          execute(batch, owner, shuffle, spark)
        } finally health.close()
      } finally spark.stop()
    } finally shuffle.close()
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
        batch.inputs.keySet, shuffle, db, owner, batch.options,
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
            batch.options, batch.requireProtection.contains(step), writer = true) { data =>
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
