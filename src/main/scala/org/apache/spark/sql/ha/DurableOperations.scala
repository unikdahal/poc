package org.apache.spark.sql.ha

import java.util.concurrent.{TimeUnit, TimeoutException}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

/** The engine and a separate Flight gateway must agree on request identity,
  * page validation, fencing and storage. Reading an already published result
  * requires neither a live SparkContext nor an RPC to the original engine.
  */
abstract class DurableOperations private[ha] (hadoop: Configuration, store: String => RunStore,
    key: KeyRef, root: String, release: String, options: Map[String, String]) {
  require(new Path(root).isAbsolute && release.nonEmpty)
  S3.validate(root, options, production = !options.get("mode").contains("local"))
  private[ha] val limits = ResultLimits(options)
  private[ha] val domain = Codec.digest((release, key.fingerprint, root, options.toSeq.sorted))

  private[ha] val registry = new OperationRegistry(key, domain)
  private[ha] val cache = com.google.common.cache.CacheBuilder.newBuilder()
    .maximumSize(16).expireAfterAccess(60, TimeUnit.SECONDS).build[String, ResultIndex]()

  private[ha] def requestHash(id: OperationId, sql: String, durable: Boolean): String =
    Codec.digest((domain, id.run, sql, durable))

  private[ha] def submit(id: OperationId, sql: String): (ArrowResult, Int)

  def cancel(id: OperationId): Unit = withStore(id)(_.cancelOperation(domain))

  private[ha] def withStore[A](id: OperationId)(body: RunStore => A): A = {
    val db = store(id.run)
    try {
      require(db.id == id.run, "Store factory changed operation identity")
      body(db)
    } finally db.close()
  }

  /** Lookup requires only the authenticated identity. A second engine waits
    * for an old lease to lapse, or returns its winning result. Never steal it. */
  def recover(id: OperationId): ArrowResult = recoverPosition(id)._1

  private[ha] def recoverPosition(id: OperationId): (ArrowResult, Int) = {
    val sql = withStore(id)(db => registry.decrypt(id, db.registered(domain)))
    submit(id, sql)
  }

  def acknowledged(id: OperationId): Int = withStore(id)(_.cursor(domain, None))
  def acknowledge(id: OperationId, index: Int): Int = withStore(id)(_.cursor(domain, Some(index)))

  private[ha] def directory(app: String, term: Long) = new Path(root, s"$app/result/$term")

  private def index(db: RunStore, pin: Boolean): (ResultIndex, Int) = {
    val (application, term, next) = db.resultLocation(domain, pin)
    val resolved = Option(cache.getIfPresent(application)).getOrElse {
      val manifest = ArrowResults.decode(db.read("output/arrow").getOrElse(
        throw new IllegalArgumentException("Result unavailable")))
      val found = manifest.index(directory(application, term), limits)
      cache.put(application, found)
      found
    }
    require(next >= 0 && next <= resolved.result.pages.size, "Invalid result cursor")
    resolved -> next
  }

  private[ha] def position(db: RunStore): (ArrowResult, Int) = {
    val (found, next) = index(db, pin = false)
    found.result -> next
  }
  private[ha] def delivery(id: OperationId): (ArrowResult, Int) = withStore(id)(position)
  def resume(id: OperationId): ArrowResult = delivery(id)._1

  /** Fetch by absolute page index. The gateway advances its cursor only upon
    * acknowledgement. Repeating a request returns the same Arrow IPC bytes. */
  def fetch(id: OperationId, index: Int): Array[Byte] = readPage(id, index, deliveryOnly = false)

  private[ha] def readPage(id: OperationId, index: Int, deliveryOnly: Boolean): Array[Byte] =
    RunStore.use(new Storage.ResultCursor(hadoop))(cursor => readPage(id, index, deliveryOnly, cursor).copyIpc())

  private[ha] def streamPages(id: OperationId, first: Int, end: Int, ready: () => Boolean)
      (send: (Int, Array[Byte]) => Unit): Unit =
    streamVerified(id, first, end, ready)((page, frame) => send(page, frame.copyIpc()))

  private[ha] def streamVerified(id: OperationId, first: Int, end: Int, ready: () => Boolean)
      (send: (Int, VerifiedPage) => Unit): Unit =
    RunStore.use(new Storage.ResultCursor(hadoop)) { cursor =>
      var page = first
      while (page < end && ready()) {
        val bytes = readPage(id, page, deliveryOnly = true, cursor = cursor)
        send(page, bytes)
        page += 1
      }
    }

  private def readPage(id: OperationId, index: Int, deliveryOnly: Boolean,
      cursor: Storage.ResultCursor): VerifiedPage = withStore(id) { db =>
      val start = System.nanoTime()
      val (result, next) = this.index(db, pin = true)
      require(!deliveryOnly || index >= next, "Stale delivery cursor")
      val bytes = result.fetch(cursor, key, index)
      if (System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(60))
        throw new TimeoutException("Read lease expired")
      RecoveryMetrics.deliveredBytes.add(bytes.length.toLong)
      RecoveryMetrics.fetchNanos.add(System.nanoTime() - start)
      RecoveryMetrics.fetches.increment()
      bytes
    }
}
