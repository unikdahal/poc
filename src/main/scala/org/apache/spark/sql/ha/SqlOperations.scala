package org.apache.spark.sql.ha

import java.io.DataInputStream
import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.util.{SerializableConfiguration, ThreadUtils}
import scala.util.control.NonFatal

/** The gateway must derive this identity from its authenticated principal.
  * An operation UUID alone is never sufficient to read or cancel a result. */
final case class OperationId(tenant: String, principal: String, handle: UUID) {
  require(tenant.nonEmpty && principal.nonEmpty && handle != null)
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
    root: String, release: String, options: Map[String, String] = Map.empty) {
  require(new Path(root).isAbsolute && release.nonEmpty)
  require(parent.version == "3.5.8")
  S3.validate(root, options, production = !options.get("mode").contains("local"))
  private val policy = RecoveryPolicy(options)
  private val leaseMs = options.getOrElse("leaseSeconds", "30").toLong * 1000L
  private val attempts = options.getOrElse("maxAttempts", "5").toInt
  require(leaseMs >= 3000 && leaseMs <= 600000 && attempts > 0 && attempts <= 100)
  private val sc = parent.sparkContext
  private val conf = sc.getConf
  private val retained = options.getOrElse("shuffleStorage", "archive") match {
    case "archive" | "hybrid" => false
    case "celeborn" => true
    case _ => throw new IllegalArgumentException("Invalid shuffle storage")
  }
  require(!retained || (!conf.getBoolean("spark.celeborn.client.application.unregister.enabled", true)
    && !org.apache.spark.shuffle.celeborn.SparkUtils.fromSparkConf(conf).authEnabledOnClient))
  private val inputs = options.collect { case (k, v) if k.startsWith("input.") => k.drop(6) -> v }
  require(inputs.keys.forall(_.matches("[a-z][a-z0-9_]{0,63}")))
  private val required = options.getOrElse("requireProtection", "false").toBoolean
  private val domain = Codec.digest((release, key.fingerprint, root, options.toSeq.sorted))

  private def withStore[A](id: OperationId)(body: RunStore => A): A = {
    val db = store(id.run)
    try {
      require(db.id == id.run, "Store factory changed operation identity")
      body(db)
    } finally db.close()
  }

  /** Resume an interrupted query by resubmitting the same authenticated handle
    * and SQL. A complete result is served without any Spark actions. */
  def execute(id: OperationId, sql: String): ArrowResult = withStore(id) { db =>
    require(sql.trim.nonEmpty)
    db.init(Codec.digest((domain, id.run, sql)))
    val started = System.nanoTime()
    db.claim(leaseMs, attempts) match {
      case None => result(db)
      case Some(owner) =>
        val session = parent.newSession()
        val group = id.run + "-" + owner.term
        val saved = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
        val lease = new LeaseMonitor(leaseMs, started)
        val loss = new AtomicReference[Throwable]()
        val timer = Executors.newSingleThreadScheduledExecutor(
          ThreadUtils.namedThreadFactory("ha-operation-lease"))
        val shuffle = new DriverShuffle(db.status.application, owner.term, conf, key, retained)
        try {
          db.record(owner, "operation/domain", domain)
          sc.setJobGroup(group, "Recoverable SQL", interruptOnCancel = true)
          timer.scheduleWithFixedDelay(new Runnable {
            override def run(): Unit = if (loss.get() == null) {
              try lease.renew(db.renew(owner, leaseMs))
              catch {
                case NonFatal(e) =>
                  loss.set(e)
                  sc.cancelJobGroup(group)
              }
            }
          }, leaseMs / 4, leaseMs / 4, TimeUnit.MILLISECONDS)
          if (required) {
            session.conf.set("spark.sql.autoBroadcastJoinThreshold", -1L)
            session.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", -1L)
          }
          session.conf.set("spark.sql.adaptive.localShuffleReader.enabled", false)
          session.conf.set("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", false)
          if (retained) shuffle.writer()
          inputs.foreach { case (name, path) =>
            require(new Path(path).isAbsolute && !path.exists("*?{}[]".contains(_)))
            db.record(owner, s"snapshot/$name", Storage.manifest(path, sc.hadoopConfiguration))
            val schema = db.read(s"schema/$name").getOrElse {
              val json = session.read.parquet(path).schema.json
              db.record(owner, s"schema/$name", json)
              json
            }
            session.read.schema(DataType.fromJson(schema).asInstanceOf[StructType])
              .parquet(path).createOrReplaceTempView(name)
          }
          RecoverySQL.execute(session, sql, "result", inputs.keySet, shuffle, db, owner,
            options, root, required) { data =>
            val pages = SqlOperations.spool(data, s"$root/${shuffle.run}/result/${owner.term}", key)
            Option(loss.get()).foreach(e => throw e)
            db.publish(owner, "arrow", Codec.encode(pages), last = true)
            pages
          }
        } catch {
          case NonFatal(e) =>
            RunStore.preserve(e)(db.retry(owner, "operation_failed"))
            throw e
        } finally {
          timer.shutdownNow()
          sc.setLocalProperties(saved)
          shuffle.close()
        }
    }
  }

  private def result(db: RunStore): ArrowResult = {
    require(db.read("operation/domain").contains(domain), "Unknown operation")
    require(db.status.state == "SUCCEEDED", "Operation is not complete")
    Codec.decode(db.read("output/arrow").get, classOf[ArrowResult])
  }

  def resume(id: OperationId): ArrowResult = withStore(id)(result)
  /** Removing the result prefix also retires the read capability. A replay
    * cannot resurrect the operation because compact preserves the run row. */
  def expire(id: OperationId): Unit = withStore(id) { db =>
    require(db.read("operation/domain").contains(domain), "Unknown operation")
    val retention = options.getOrElse("retentionSeconds", "86400").toLong
    require(retention >= 60L && retention <= 365L * 86400)
    val application = db.retired(retention * 1000)
    Storage.cleanRun(sc.hadoopConfiguration, root, application)
    db.compact(retention * 1000)
  }

  def cancel(id: OperationId): Unit = withStore(id) { db =>
    require(db.read("operation/domain").contains(domain), "Unknown operation")
    val group = id.run + "-" + db.status.term
    db.cancel()
    sc.cancelJobGroup(group)
  }

  /** Convert only a single bounded IPC page for a row-oriented gateway. */
  def rows(id: OperationId, index: Int): Vector[org.apache.spark.sql.Row] = {
    val (rows, schema) = ArrowConverters.fromBatchWithSchemaIterator(
      Iterator.single(fetch(id, index)), null)
    val convert = org.apache.spark.sql.catalyst.CatalystTypeConverters.createToScalaConverter(schema)
    rows.map(row => convert(row).asInstanceOf[org.apache.spark.sql.Row]).toVector
  }

  /** Fetch by absolute page index. The gateway advances its cursor only upon
    * acknowledgement. Repeating a request returns the same Arrow IPC bytes. */
  def fetch(id: OperationId, index: Int): Array[Byte] = withStore(id) { db =>
    val page = result(db).pages(index)
    require(page.obj.file.startsWith(s"$root/${db.status.application}/result/"))
    val in = new DataInputStream(Storage.openObject(sc.hadoopConfiguration, page.obj))
    try {
      val bytes = key.cipher("arrow/" + page.obj.file, 1).decode(in, in.readUnsignedByte(), 0)
      require(in.read() == -1)
      bytes.drop(4)
    } finally in.close()
  }
}

private[ha] object SqlOperations {
  def spool(data: DataFrame, directory: String, key: KeyRef): ArrowResult = {
    val spark = data.sparkSession
    val schema = data.schema
    val zone = spark.sessionState.conf.sessionLocalTimeZone
    val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
    val pages = data.queryExecution.toRdd.mapPartitions { rows =>
      val batches = ArrowConverters.toBatchWithSchemaIterator(rows, schema, 4096,
        4L * 1024 * 1024, zone, false)
      batches.map { ipc =>
        val file = Storage.uniquePath(new Path(directory), ".arrow")
        val data = ByteBuffer.allocate(ipc.length + 4).putInt(ipc.length + 4).put(ipc).array()
        val packet = key.cipher("arrow/" + file.toString, 1).encode(data, 0, 0, 0, encodedBlock = true)
        val obj = Storage.writeObject(conf.value, file)(_.write(packet))
        ArrowPage(obj, batches.rowCountInLastBatch)
      }
    }.collect().toVector
    ArrowResult(schema.json, pages, zone)
  }
}
