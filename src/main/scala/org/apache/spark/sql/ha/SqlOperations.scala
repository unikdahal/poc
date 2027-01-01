package org.apache.spark.sql.ha

import java.util.UUID
import java.util.concurrent.{TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.types.{DataType, StructType}
import scala.util.control.NonFatal

/** The gateway must derive this identity from its authenticated principal.
  * An operation UUID alone is never sufficient to read or cancel a result. */
final case class OperationId(tenant: String, principal: String, handle: UUID) {
  require(handle != null && Seq(tenant, principal).forall(s => s != null && s.trim.nonEmpty &&
    s.length <= 512 && java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(s)))
  private[ha] val run: String = "op" + Codec.digest(Seq(tenant, principal, handle.toString))
}
case class ArrowPage(obj: CheckpointObject, rows: Long)
case class ArrowResult(schema: String, pages: Vector[ArrowPage], timeZone: String) {
  def rows: Long = pages.iterator.map(_.rows).sum
}

/** Embed once per trusted engine configuration. Each statement gets an isolated
  * SparkSession, SQL scope, job group, lease and shuffle namespace. The service
  * never stops the caller's SparkContext or cancels another operation's jobs.
  *
  * The store factory returns a fresh handle for the supplied opaque run id.
  * Policies, input bindings, release identity and keys are server-controlled.
  */
final class SqlOperations(parent: SparkSession, store: String => RunStore, key: KeyRef,
    root: String, release: String, options: Map[String, String] = Map.empty)
    extends DurableOperations(parent.sparkContext.hadoopConfiguration, store, key, root, release, options) {
  require(parent.version == "3.5.8")
  private val retention = options.getOrElse("retentionSeconds", "86400").toLong
  require(retention >= 60L && retention <= 365L * 86400)
  private val recoveryWait = options.getOrElse("recoveryWaitSeconds", "45").toLong
  require(recoveryWait >= 0 && recoveryWait <= 600)
  private val leaseMs = options.getOrElse("leaseSeconds", "30").toLong * 1000L
  private val attempts = options.getOrElse("maxAttempts", "5").toInt
  require(leaseMs >= 3000 && leaseMs <= 600000 && attempts > 0 && attempts <= 100)
  private val sc = parent.sparkContext
  private val conf = sc.getConf
  private val policy = RecoveryPolicy(options)
  private val client = Batch.shuffleSettings(conf)
  if (client.authEnabledOnClient) {
    val window = options.getOrElse("celebornRetentionSeconds", "0").toLong
    require(window > leaseMs / 1000 + recoveryWait && window <= 365L * 86400,
      "Declare a Celeborn master timeout longer than the lease and routing wait")
  }
  private val inputs = options.collect { case (k, v) if k.startsWith("input.") => k.drop(6) -> v }
  require(inputs.keys.forall(_.matches("[a-z][a-z0-9_]{0,63}")))
  // A configured catalog is a connection, not a grant. The service resolver
  // chooses a policy for the authenticated caller on every RPC. Both grant
  // lists enter the immutable domain, including on fetch and acknowledgement.
  private def grants(name: String, size: Int): Set[Vector[String]] =
    options.get(name).iterator.flatMap(_.split(",", -1).iterator).map { raw =>
      val parts = raw.trim.split("[.]", -1).toVector
      require(parts.size == size && parts.forall(_.matches("[a-zA-Z_][a-zA-Z0-9_-]*")) &&
        options.get("spark.sql.catalog." + parts.head).contains(
          classOf[org.apache.iceberg.spark.SparkCatalog].getName), s"Invalid $name grant")
      parts
    }.toSet
  private val namespaces = grants("icebergReadNamespaces", 2)
  private val tables = grants("icebergReadTables", 3)

  private def authorizedInputs(plan: LogicalPlan): Vector[(String, String)] = {
    // Authorize the entire tree, including subqueries, before doing any I/O.
    val names = plan.collectWithSubqueries { case r: UnresolvedRelation =>
      val parts = r.multipartIdentifier.toVector
      require(!r.isStreaming && r.options.isEmpty && (parts.size match {
        case 1 => inputs.contains(parts.head)
        case 3 => tables(parts) || namespaces(parts.take(2))
        case _ => false
      }), "Input not authorized")
      parts
    }
    names.iterator.filter(_.size == 1).map(_.head).toSet.toVector.sorted.map { name =>
      val path = inputs(name)
      require(new Path(path).isAbsolute && !path.exists("*?{}[]".contains(_)))
      name -> path
    }
  }
  private val bypassMiB = options.getOrElse("interactiveBypassMiB", "0").toInt
  require(bypassMiB >= 0 && bypassMiB <= 1024)
  private val required = options.getOrElse("requireProtection", "false").toBoolean
  private val gate = EngineAdmission(sc)
  def prometheus: String = gate.metrics + RangePipeline.metrics + LeaseMonitor.metrics +
    RecoveryMetrics.prometheus + JournalPools.prometheus

  private def admitted[A](id: OperationId)(work: => A): A = gate.run(id.tenant) {
    val previous = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
    if (conf.get("spark.scheduler.mode", "FIFO").equalsIgnoreCase("FAIR"))
      sc.setLocalProperty("spark.scheduler.pool", "ha-" + Digest(id.tenant))
    try work finally sc.setLocalProperties(previous)
  }

  def execute(id: OperationId, sql: String): ArrowResult = executeRegistered(id, sql)

  def executeRegistered(id: OperationId, sql: String): ArrowResult = submit(id, sql)._1

  /** Capture the delivery position with the manifest. Row-oriented gateways
    * must also recheck it on each subsequent page read. */
  def executeForDelivery(id: OperationId, sql: String): (ArrowResult, Int) = submit(id, sql)

  private[ha] def submit(id: OperationId, sql: String): (ArrowResult, Int) = admitted(id) {
    run[(ArrowResult, Int)](id, sql, durable = true, db => position(db)) {
      (db, owner, data, application, check) =>
        val dir = directory(application, owner.term)
        val packed = ArrowResults.spool(data, dir.toString, key, limits, check)
        val resolved = packed.index(dir, limits)
        check()
        db.publishResult(owner, domain, resolved.result.pages.size, ArrowResults.encode(packed))
        RecoveryMetrics.resultBytes.add(packed.packs.iterator.map(_.obj.length).sum)
        cache.put(application, resolved)
        resolved.result -> 0
    }
  }

  /** The consumer must discard provisional rows after any failure. Only
    * durable execution offers acknowledged, resumable delivery. */
  def stream(id: OperationId, sql: String, mode: StreamMode)
      (consume: ArrowBatch => Unit): StreamResult =
    streamObserved(id, sql, mode, _ => ())(consume)

  // Trusted engine observer. Read the final physical plan while the operation
  // still owns its scope. No SQL or plan text is sent to the caller.
  private[ha] def streamObserved(id: OperationId, sql: String, mode: StreamMode,
      observe: org.apache.spark.sql.execution.SparkPlan => Unit)
      (consume: ArrowBatch => Unit): StreamResult = admitted(id) {
    mode match {
      case StreamMode.Ordinary =>
        val frame = RecoveryMetrics.timed("planning")(ordinaryPlan(id, sql))
        val output = RecoveryMetrics.timed("collect")(deliverOrdinary(id, frame, () => (), consume))
        observe(frame.queryExecution.executedPlan)
        output
      case StreamMode.ShuffleOnly =>
        run[StreamResult](id, sql, durable = false, _ =>
          throw new IllegalStateException("Cannot resume a provisional stream")) {
          (db, owner, data, _, check) =>
            val output = RecoveryMetrics.timed("collect")(ArrowResults.stream(data, limits, check, consume))
            observe(data.queryExecution.executedPlan)
            RecoveryMetrics.timed("publish")(db.publish(owner, "stream", Codec.digest(output), last = true))
            output
        }
    }
  }

  private def ordinaryPlan(id: OperationId, sql: String): DataFrame = {
    require(!required && sql.trim.nonEmpty && sql.length <= 1024 * 1024,
      "Cannot run provisional statement")
    val session = parent.newSession()
    options.get("ordinaryAdaptiveFanout").foreach(value =>
      session.conf.set("spark.sql.ha.ordinary.adaptiveFanout.enabled", value.toBoolean))
    session.withActive {
      sc.setJobGroup(id.run + "-ordinary", "Interactive planning", interruptOnCancel = true)
      Replay.checkText(sql)
      val plan = org.apache.spark.sql.catalyst.analysis.CTESubstitution(
        session.sessionState.sqlParser.parseQuery(sql))
      authorizedInputs(plan).foreach { case (name, path) =>
        session.read.parquet(path).createOrReplaceTempView(name)
      }
      Replay.checkParsed(plan, session, inputs.keySet)
      val bound = IcebergSnapshots.current(plan, session, options)
      Replay.checkInputs(bound, inputs.keySet)
      val frame = org.apache.spark.sql.Dataset.ofRows(session, bound)
      Replay.checkAnalyzed(frame.queryExecution.analyzed)
      frame
    }
  }

  /** Only the trusted gateway may opt anonymous-request (new, provisional)
    * reads into the low-cost path. An explicit recovery request always wins. */
  private[ha] def interactive(id: OperationId, sql: String): Option[DataFrame] = {
    if (required || bypassMiB == 0) return None
    admitted(id) {
      val data = ordinaryPlan(id, sql)
      val budget = BigInt(bypassMiB) * 1024 * 1024
      val simple = Set("Project", "Filter", "SubqueryAlias", "View", "LogicalRelation",
        "DataSourceV2Relation", "Range", "OneRowRelation")
      val analyzed = data.queryExecution.analyzed
      val cheap = analyzed.collect { case p =>
        simple(p.getClass.getSimpleName) && p.subqueries.isEmpty &&
          p.stats.sizeInBytes >= 0 && p.stats.sizeInBytes <= budget
      }.forall(identity)
      if (cheap) Some(data) else None
    }
  }

  private def deliverOrdinary(id: OperationId, frame: DataFrame, check: () => Unit,
      consume: ArrowBatch => Unit): StreamResult = frame.sparkSession.withActive {
    sc.setJobGroup(id.run + "-ordinary", "Interactive read", interruptOnCancel = true)
    ArrowResults.stream(frame, limits, check, consume)
  }

  private[ha] def deliver(id: OperationId, frame: DataFrame, check: () => Unit)
      (consume: ArrowBatch => Unit): StreamResult =
    admitted(id)(deliverOrdinary(id, frame, check, consume))

  private def run[A](id: OperationId, sql: String, durable: Boolean, completed: RunStore => A)
      (consume: (RunStore, Owner, DataFrame, String, () => Unit) => A): A = withStore(id) { db =>
    require(sql.trim.nonEmpty)
    val registration = Some(domain -> (if (durable) registry.encrypt(id, sql) else ""))
    val digest = requestHash(id, sql, durable)
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(recoveryWait)
    var started = System.nanoTime()
    var claim = db.admission(digest, leaseMs, attempts, registration)
    var delay = 100L
    while (claim.isEmpty && db.status.state == "RUNNING") {
      if (deadline - System.nanoTime() <= 0) throw new TimeoutException("Operation still running")
      Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextLong(delay / 2, delay + 1))
      delay = math.min(2000L, delay * 2)
      started = System.nanoTime()
      claim = db.claim(leaseMs, attempts)
    }
    claim match {
      case None => completed(db)
      case Some(owner) =>
        val session = parent.newSession()
        val group = id.run + "-" + owner.term
        val saved = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
        val lease = new LeaseMonitor(leaseMs, started)
        val loss = new AtomicReference[Throwable]()
        var timer: java.util.concurrent.ScheduledFuture[_] = null
        val shuffle = new DriverShuffle(db.applicationId, owner.term, conf, key, Some(client))
        try {
          sc.setJobGroup(group, "Recoverable SQL", interruptOnCancel = true)
          timer = EngineAdmission.renewals.scheduleWithFixedDelay(new Runnable {
            override def run(): Unit = if (loss.get() == null) {
              try lease.renew(db.renew(owner, leaseMs))
              catch {
                case NonFatal(e) =>
                  loss.set(e)
                  sc.cancelJobGroup(group)
              }
            }
          }, leaseMs / 4, leaseMs / 4, TimeUnit.MILLISECONDS)
          if (required || owner.term > 1) shuffle.prepare()
          // The shared engine keeps its production Comet shuffle policy for
          // unscoped statements. Only this private session needs Spark exchanges
          // for Protect to replace before the native Comet writer runs.
          if (conf.getBoolean("spark.comet.enabled", false) ||
              session.conf.getOption("spark.comet.shuffle.enabled").isDefined)
            session.conf.set("spark.comet.shuffle.enabled", false)
          if (required) {
            session.conf.set("spark.sql.autoBroadcastJoinThreshold", -1L)
            session.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", -1L)
          }
          session.conf.set("spark.sql.adaptive.localShuffleReader.enabled", false)
          session.conf.set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", false)
          def prepare(plan: LogicalPlan): Unit = {
            val bindings = authorizedInputs(plan)
            bindings.foreach { case (name, path) =>
              db.record(owner, s"snapshot/$name", Storage.manifest(path, sc.hadoopConfiguration))
              val savedSchema = if (owner.term == 1) None else db.read(s"schema/$name")
              val schema = savedSchema.getOrElse {
                val json = session.read.parquet(path).schema.json
                db.record(owner, s"schema/$name", json)
                json
              }
              session.read.schema(DataType.fromJson(schema).asInstanceOf[StructType])
                .parquet(path).createOrReplaceTempView(name)
            }
          }
          RecoverySQL.execute(session, sql, "result", inputs.keySet, shuffle, db, owner,
            options, required, prepare, usesRdd = true) { data =>
            def check(): Unit = {
              Option(loss.get()).foreach(e => throw e)
              if (Thread.currentThread().isInterrupted) throw new InterruptedException()
            }
            consume(db, owner, data, shuffle.run, () => check())
          }
        } catch {
          case e: InterruptedException =>
            sc.cancelJobGroup(group)
            RunStore.preserve(e)(db.retry(owner, "interrupted"))
            throw e
          case NonFatal(e) =>
            RunStore.preserve(e)(db.retry(owner, "operation_failed"))
            throw e
        } finally {
          if (timer != null) timer.cancel(true)
          sc.setLocalProperties(saved)
          RecoveryMetrics.timed("teardown")(shuffle.close())
        }
    }
  }

  private def collectResult(db: RunStore): Unit = try {
    val application = db.retireResult(domain, retention * 1000)
    cache.invalidate(application)
    Storage.cleanRun(sc.hadoopConfiguration, root, application)
    db.compact(retention * 1000)
    db.forgetResult(domain)
    RecoveryMetrics.cleanups.increment()
  } catch {
    case NonFatal(error) =>
      RecoveryMetrics.cleanupFailures.increment()
      throw error
  }
  def expire(id: OperationId): Unit = withStore(id)(collectResult)

  /** Run from a trusted maintenance worker sharing the same server policy.
    * Crashes after retirement leave an inaccessible row eligible for retry. */
  def sweep(limit: Int, dryRun: Boolean): Vector[String] = {
    val probe = store("maintenance")
    val ids = try probe.due(domain, retention * 1000, limit) finally probe.close()
    if (!dryRun) ids.foreach { run =>
      require(run.matches("op[0-9a-f]{64}"))
      val db = store(run)
      try {
        require(db.id == run)
        collectResult(db)
      } finally db.close()
    }
    ids
  }

  override def cancel(id: OperationId): Unit = withStore(id) { db =>
    db.cancelOperation(domain)
    sc.cancelJobGroup(id.run + "-" + db.status.term)
  }

  /** Convert only a single bounded IPC page for a row-oriented gateway. */
  def rows(id: OperationId, index: Int): Vector[org.apache.spark.sql.Row] =
    decodeRows(fetch(id, index))

  def deliveryRows(id: OperationId, index: Int): Vector[org.apache.spark.sql.Row] =
    decodeRows(readPage(id, index, deliveryOnly = true))

  private def decodeRows(bytes: Array[Byte]): Vector[org.apache.spark.sql.Row] = {
    val (rows, schema) = ArrowConverters.fromBatchWithSchemaIterator(Iterator.single(bytes), null)
    val convert = org.apache.spark.sql.catalyst.CatalystTypeConverters.createToScalaConverter(schema)
    rows.map(row => convert(row).asInstanceOf[org.apache.spark.sql.Row]).toVector
  }
}
