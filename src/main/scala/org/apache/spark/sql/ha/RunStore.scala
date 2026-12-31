package org.apache.spark.sql.ha

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, SQLException}
import java.util.{Properties, UUID}

object Digest {
  def apply(value: String): String =
    java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8)))
}

case class Owner(term: Long, token: String)
case class Run(state: String, term: Long, owner: String, deadline: Long, application: String)
case class Deadlines(launch: Long, heartbeat: Long, progress: Long, attempt: Long)
case class Attempt(term: Long, started: Long, heartbeat: Long, progress: Long, ended: Long,
    app: String, reason: String, produced: Long, reused: Long, storedBytes: Long)

class Fenced extends IllegalStateException("Driver ownership expired or was revoked")

/** One short transaction per decision. No Spark calls or network file reads under the row lock. */
final class RunStore(url: String, val id: String, properties: Properties = new Properties,
    sharedPool: Option[javax.sql.DataSource] = None) {
  require(id.matches("[A-Za-z0-9_-]{1,100}"), "Invalid run ID")
  require(url.startsWith("jdbc:postgresql:") || url.startsWith("jdbc:h2:"))
  private val postgres = url.startsWith("jdbc:postgresql:")

  private val client = if (postgres && sharedPool.isEmpty)
    Some(new JournalPools.Client(url, properties)) else None
  @volatile private var closed = false
  @volatile private var checked = false

  // Closing a handle must neither close a caller's DataSource nor interrupt another run.
  def close(): Unit = closed = true

  /** Do not retry a failed commit here. A broken connection can hide a durable commit. */
  private[ha] def transaction[A](action: Connection => A): A = RecoveryMetrics.observeTransaction {
    require(!closed, "Closed journal handle")
    def execute(db: Connection): A = {
      db.setAutoCommit(false)
      try {
        if (postgres && sharedPool.isDefined) {
          JournalPools.configureExternal(db)
          if (!checked) {
            JournalMigrations.verify(db)
            checked = true
          }
        }
        val result = action(db)
        db.commit()
        result
      } catch {
        case t: Throwable => RunStore.preserve(t)(db.rollback()); throw t
      }
    }
    client match {
      case Some(pool) => pool.withConnection(execute)
      case None => RunStore.use(sharedPool.map(_.getConnection)
        .getOrElse(DriverManager.getConnection(url, properties)))(execute)
    }
  }

  // Only for a single SQL statement whose success cannot require a later
  // rollback. PostgreSQL commits the statement before the driver returns.
  // Caller-supplied pools still need transaction-local durability settings.
  private def single[A](action: Connection => A): A = client match {
    case Some(pool) => RecoveryMetrics.observeTransaction {
      require(!closed, "Closed journal handle")
      pool.withConnection { db =>
        require(db.getAutoCommit, "Unexpected journal connection state")
        action(db)
      }
    }
    case None => transaction(action)
  }

  /** A plain INSERT makes a duplicate roll back the entire statement, even
    * predecessor UPDATEs in writable CTEs. Only a definite unique violation
    * can take the comparison path. Never retry a timeout or a lost reply.
    * The fallback uses a new snapshot and rechecks the owner after any wait.
    */
  private def insertOnce(write: Connection => Unit)(compare: => Unit): Unit = {
    def attempt(db: Connection): Boolean = try {
      write(db)
      true
    } catch {
      case e: SQLException if e.getSQLState == "23505" && db.getAutoCommit => false
    }
    // External pools need explicit rollback before checking a duplicate.
    val fresh = if (client.isDefined) single(attempt) else try {
      transaction(write)
      true
    } catch {
      case e: SQLException if e.getSQLState == "23505" => false
    }
    if (!fresh) compare
  }

  private def statement[A](db: Connection, sql: String, args: Seq[Any])(f: PreparedStatement => A): A =
    RunStore.use(db.prepareStatement(sql)) { p =>
      args.zipWithIndex.foreach { case (v, n) => p.setObject(n + 1, v) }
      f(p)
    }

  private def update(db: Connection, sql: String, args: Any*): Int =
    statement(db, sql, args)(_.executeUpdate())

  private def one[A](db: Connection, sql: String, args: Any*)(read: ResultSet => A): Option[A] =
    statement(db, sql, args) { p =>
      val rs = p.executeQuery()
      if (rs.next()) Some(read(rs)) else None
    }

  private val clockMs = "floor(extract(epoch from clock_timestamp()) * 1000)::bigint"

  private def now(db: Connection): Long =
    if (postgres) one(db, s"select $clockMs")(_.getLong(1)).get
    else one(db, "select current_timestamp")(_.getTimestamp(1).getTime).get

  private def application(): String = "ha" + UUID.randomUUID.toString.replace("-", "")

  def init(request: String): Unit = transaction { db =>
    if (!postgres) JournalMigrations.fixture(db)
    val inserted = try {
      update(db, """insert into ha_runs
        (run_id,request_hash,state,term,owner,deadline,application,next_shuffle)
        values (?,?,'READY',0,'',0,?,1)""" +
        (if (postgres) " on conflict (run_id) do nothing" else ""), id, request, application())
    } catch { case ex: SQLException if !postgres && ex.getSQLState == "23505" => 0 }
    // A conflicting PostgreSQL insert can wait on an uncommitted run. Use a fresh
    // READ COMMITTED statement snapshot before checking the winning request.
    if (inserted == 0) verify(db, request)
  }

  private def verify(db: Connection, request: String): Unit =
    require(one(db, "select request_hash from ha_runs where run_id=?", id)(_.getString(1))
      .contains(request), s"Unknown run $id or different request")

  def verify(request: String): Unit = transaction(verify(_, request))

  /** Read-only routing probe. Never let a repeated UUID select a result
    * produced for different SQL or a different server policy. */
  private[ha] def published(request: String): Boolean = transaction { db =>
    one(db, "select request_hash,state from ha_runs where run_id=?", id) { r =>
      require(r.getString(1) == request, "Different operation request")
      r.getString(2) == "SUCCEEDED"
    }.getOrElse(false)
  }

  // Immutable for the entire lifetime of the run. Cache only a committed
  // INSERT on this handle. Never cache the term, owner, deadline or state.
  @volatile private var createdApplication: Option[String] = None
  private[ha] def applicationId: String = createdApplication.getOrElse(status.application)

  // A successful INSERT of a registered SQL operation proves that no earlier
  // step could have pinned this operation's inputs. Never infer this merely
  // from a term number, a lookup, a duplicate admission or an ambiguous reply.
  private val freshOperation = new java.util.concurrent.atomic.AtomicReference[Owner]()
  private[ha] def takeFreshOperation(owner: Owner): Boolean =
    freshOperation.compareAndSet(owner, null)

  def admit(request: String, leaseMs: Long, maxAttempts: Int): Option[Owner] =
    admission(request, leaseMs, maxAttempts, None)

  private[ha] def admission(request: String, leaseMs: Long, maxAttempts: Int,
      registration: Option[(String, String)]): Option[Owner] = RecoveryMetrics.timed("admission") {
    require(leaseMs > 0 && maxAttempts > 0)
    if (!postgres) init(request)
    val app = application()
    val first = Owner(1L, UUID.randomUUID.toString)
    // All writes in a new registration depend on RETURNING from the previous
    // one. A duplicate inserts nothing, even if another session just won.
    val inserted = postgres && single { db =>
      val freshRun = s"""with fresh as (
        insert into ha_runs (run_id,request_hash,state,term,owner,deadline,application,next_shuffle)
        values (?,?,'RUNNING',1,?,$clockMs + ?,?,1)
        on conflict (run_id) do nothing returning run_id,term,deadline)"""
      val attempt = """insert into ha_attempts (run_id,term,started)
        select run_id,term,deadline - ? from fresh"""
      val count = registration match {
        case None => update(db, freshRun + " " + attempt, id, request, first.token, leaseMs, app, leaseMs)
        case Some((domain, payload)) =>
          update(db, freshRun + ", started as (" + attempt + """ returning run_id)
            insert into ha_operations (run_id,domain_hash,ciphertext) select run_id,?,? from started""",
            id, request, first.token, leaseMs, app, leaseMs, domain, payload)
      }
      count == 1
    }
    if (inserted) {
      createdApplication = Some(app)
      if (registration.nonEmpty) freshOperation.set(first)
      Some(first)
    } else transaction { db =>
      // Use a fresh snapshot to see the winner after a conflicting insert.
      if (postgres) verify(db, request)
      val claimed = claim(db, leaseMs, maxAttempts)
      if (claimed.exists(_.term == 1)) registration.foreach { case (domain, payload) =>
        update(db, "insert into ha_operations (run_id,domain_hash,ciphertext) values (?,?,?)",
          id, domain, payload)
      }
      claimed
    }
  }

  private def run(db: Connection, lock: Boolean): Run = {
    val suffix = if (lock) " for update" else ""
    one(db, "select state,term,owner,deadline,application from ha_runs where run_id=?" + suffix, id) {
      rs => Run(rs.getString(1), rs.getLong(2), rs.getString(3), rs.getLong(4), rs.getString(5))
    }.getOrElse(throw new IllegalArgumentException(s"Unknown run $id"))
  }

  def status: Run = single(run(_, lock = false))

  def claim(leaseMs: Long, maxAttempts: Int): Option[Owner] =
    transaction(claim(_, leaseMs, maxAttempts))

  private def claim(db: Connection, leaseMs: Long, maxAttempts: Int): Option[Owner] = {
    val r = run(db, lock = true)
    val time = now(db)
    if (r.state == "READY" || (r.state == "RUNNING" && r.deadline <= time)) {
      if (r.state == "RUNNING") finish(db, r.term, "lease_expired")
      if (r.term >= maxAttempts && !get(db, s"reconcile/${r.term}").contains(IcebergAppend.Intent)) {
        update(db, "update ha_runs set state='FAILED',owner='',deadline=0 where run_id=?", id)
        None
      } else {
        val next = Owner(r.term + 1, UUID.randomUUID.toString)
        update(db, "update ha_runs set state='RUNNING',term=?,owner=?,deadline=? where run_id=?",
          next.term, next.token, time + leaseMs, id)
        update(db, "insert into ha_attempts (run_id,term,started) values (?,?,?)",
          id, next.term, time)
        Some(next)
      }
    } else None
  }

  // PostgreSQL must sample the clock AFTER any wait for a conflicting owner or
  // cancellation. A predicate on the locking SELECT itself can run before the wait.
  private def fence(lock: String): String =
    s"""with locked as materialized (
       select run_id,term,deadline from ha_runs
       where run_id=? and state='RUNNING' and term=? and owner=? for $lock),
       live as (select run_id,term from locked where deadline > $clockMs)"""

  private[ha] def owned[A](owner: Owner)(f: Connection => A): A = transaction { db =>
    val valid = if (postgres) {
      one(db, fence("update") + " select 1 from live", id, owner.term, owner.token)(_ => true).isDefined
    } else {
      val r = run(db, lock = true)
      r.state == "RUNNING" && r.term == owner.term && r.owner == owner.token && r.deadline > now(db)
    }
    if (!valid) throw new Fenced
    f(db)
  }

  def renew(owner: Owner, leaseMs: Long): Unit = {
    if (postgres) single { db =>
      val n = update(db, fence("update") + s"""
        update ha_runs r set deadline=$clockMs + ? from live where r.run_id=live.run_id""",
        id, owner.term, owner.token, leaseMs)
      if (n != 1) throw new Fenced
    } else owned(owner) { db =>
      update(db, "update ha_runs set deadline=? where run_id=?", now(db) + leaseMs, id)
    }
  }

  private def finish(db: Connection, term: Long, reason: String): Unit = {
    require(update(db, """update ha_attempts set ended=?, reason=?
      where run_id=? and term=? and ended=0""", now(db), reason, id, term) == 1,
      "Missing or closed journal attempt")
  }

  private def attempts(db: Connection, term: Option[Long]): Vector[Attempt] = {
    val filter = if (term.isDefined) " and term=?" else ""
    statement(db, """select term,started,heartbeat,progress,ended,app,reason,produced,reused,stored_bytes
      from ha_attempts where run_id=?""" + filter + " order by term", Seq(id) ++ term) { p =>
      val rs = p.executeQuery()
      val rows = Vector.newBuilder[Attempt]
      while (rs.next()) rows += Attempt(rs.getLong(1), rs.getLong(2), rs.getLong(3),
        rs.getLong(4), rs.getLong(5), rs.getString(6), rs.getString(7), rs.getLong(8),
        rs.getLong(9), rs.getLong(10))
      rows.result()
    }
  }

  def retired(retentionMs: Long): String = transaction(retired(_, retentionMs))

  // Preserve the run tombstone, final attempt and published outputs so a duplicate
  // submission cannot resurrect a collected run or replace its winning results.
  def compact(retentionMs: Long): Unit = transaction { db =>
    retired(db, retentionMs)
    // Preserve only writer keys for repeated cleanup after a late executor write.
    val writers = writerKeys(db)
    if (writers.nonEmpty) insert(db, "gc/writers", writers.mkString("\n"))
    update(db, "delete from ha_artifacts where run_id=? and item not like 'output/%' and item<>'gc/writers'", id)
    update(db, "delete from ha_quarantine where run_id=?", id)
    update(db, "delete from ha_attempts where run_id=? and term < ?", id, run(db, lock = false).term)
  }

  private def writerKeys(db: Connection): Vector[String] =
    get(db, "gc/writers").map(_.split("\n").toVector).getOrElse {
      statement(db, "select item from ha_artifacts where run_id=? and item like 'write/%' order by item",
        Seq(id)) { p =>
        val rs = p.executeQuery()
        val names = Vector.newBuilder[String]
        while (rs.next()) names += rs.getString(1)
        names.result()
      }
    }

  private[ha] def writerKeys: Vector[String] = transaction(db => writerKeys(db))

  private def retired(db: Connection, retentionMs: Long): String = {
    val r = run(db, lock = true)
    require(Set("FAILED", "CANCELLED", "SUCCEEDED")(r.state), "Cannot clean a resumable run")
    require(r.state == "SUCCEEDED" || get(db, IcebergAppend.Intent).isEmpty,
      "Reconcile a pending Iceberg publication before GC")
    val time = now(db)
    val all = attempts(db, None)
    require(all.forall(a => a.ended > 0 && time - a.ended >= retentionMs),
      "Retention period has not elapsed")
    r.application
  }

  def history: Vector[Attempt] = transaction(attempts(_, None))

  def pulse(owner: Owner, application: String, advanced: Boolean): Unit = owned(owner) { db =>
    val time = now(db)
    require(update(db, """update ha_attempts set app=?,heartbeat=?,
      progress=case when progress=0 or ? then ? else progress end
      where run_id=? and term=? and ended=0""",
      application, time, advanced, time, id, owner.term) == 1)
  }

  private def release(db: Connection, term: Long, reason: String): Unit = {
    finish(db, term, reason)
    update(db, "update ha_runs set state='READY',deadline=0,owner='' where run_id=?", id)
  }

  /** Revoke before signalling the process. A resumed JVM cannot race the kill to publish. */
  def monitor(owner: Owner, leaseMs: Long, limits: Deadlines): Option[String] = owned(owner) { db =>
    val a = attempts(db, Some(owner.term)).head
    val time = now(db)
    val expired =
      if (time - a.started >= limits.attempt) Some("attempt_timeout")
      else if (a.heartbeat == 0 && time - a.started >= limits.launch) Some("launch_timeout")
      else if (a.heartbeat > 0 && time - a.heartbeat >= limits.heartbeat) Some("heartbeat_timeout")
      else if (a.progress > 0 && time - a.progress >= limits.progress) Some("progress_timeout")
      else None
    expired match {
      case Some(reason) => release(db, owner.term, reason)
      case None => update(db, "update ha_runs set deadline=? where run_id=?", time + leaseMs, id)
    }
    expired
  }

  def retry(owner: Owner, reason: String = "driver_exit"): Unit =
    owned(owner)(release(_, owner.term, reason))

  /** Authorize exactly one additional claim to finish an already elected append.
    * The run id, immutable decision and term sequence cannot be changed. */
  def reconcile(): Unit = transaction { db =>
    val r = run(db, lock = true)
    require(r.state == "FAILED" && get(db, IcebergAppend.Intent).isDefined,
      "Only an exhausted run with a pending Iceberg publication can be reconciled")
    insert(db, s"reconcile/${r.term}", IcebergAppend.Intent)
    update(db, "update ha_runs set state='READY',deadline=0,owner='' where run_id=?", id)
  }

  def cancel(): Unit = transaction(cancelLocked)
  private[ha] def cancelOperation(domain: String): Unit = transaction { db =>
    require(one(db, """select 1 from ha_operations where run_id=? and domain_hash=?
      and not expired""", id, domain)(_ => true).isDefined ||
      get(db, "operation/domain").contains(domain), "Unknown operation")
    cancelLocked(db)
  }

  private def cancelLocked(db: Connection): Unit = {
    val r = run(db, lock = true)
    require(r.state == "SUCCEEDED" || get(db, IcebergAppend.Intent).isEmpty,
      "An elected Iceberg append is irrevocable. Reconcile the original run")
    if (r.state == "RUNNING") finish(db, r.term, "cancelled")
    update(db, """update ha_runs set state='CANCELLED',deadline=0,owner='' where run_id=?
      and state in ('READY','RUNNING','REPLAY_BLOCKED')""", id)
  }

  def allowReplay(restore: Boolean = false): Unit = transaction { db =>
    require(run(db, lock = true).state == "REPLAY_BLOCKED", "No blocked replay for this run")
    val (key, digest) = one(db, "select item,digest from ha_quarantine where run_id=?", id)(
      rs => (rs.getString(1), rs.getString(2))).get
    if (!restore) require(update(db,
      "delete from ha_artifacts where run_id=? and item=? and digest=?", id, key, digest) == 1)
    update(db, "delete from ha_quarantine where run_id=?", id)
    update(db, "update ha_runs set state='READY',deadline=0,owner='' where run_id=?", id)
  }

  def retained(owner: Owner, maps: Int): Unit = owned(owner) { db =>
    update(db, "update ha_attempts set reused=reused+? where run_id=? and term=?",
      maps, id, owner.term)
  }

  def seal(owner: Owner, key: String, value: String, maps: Int, bytes: Long): Unit = {
    require(key.startsWith("seal/") && maps > 0 && bytes >= 0)
    // Hash and compress outside the critical section. Concurrent seals can hold
    // SHARE together, while revocation and publication always require UPDATE.
    val packed = RunStore.pack(value)
    val digest = Digest(value)
    if (postgres) insertOnce { db =>
      val saved = one(db, fence("share") + """,
        counted as (update ha_attempts a set produced=produced+?,stored_bytes=stored_bytes+?
          from live where a.run_id=live.run_id and a.term=live.term and a.ended=0 returning a.run_id),
        saved as (insert into ha_artifacts (run_id,item,payload,digest)
          select run_id,?,?,? from counted returning run_id)
        select exists(select 1 from saved) from live""",
        id, owner.term, owner.token, maps, bytes, key, packed, digest)(_.getBoolean(1))
      require(saved.getOrElse(throw new Fenced), "Missing open attempt")
    } {
      owned(owner) { db =>
        require(get(db, key).contains(value), "Conflicting range seal")
      }
    } else owned(owner) { db =>
      if (get(db, key).isEmpty) update(db, """update ha_attempts set produced=produced+?,
        stored_bytes=stored_bytes+? where run_id=? and term=?""", maps, bytes, id, owner.term)
      insert(db, key, value)
    }
  }

  def readSeals(exchange: String): Map[Int, String] = transaction { db =>
    require(exchange.matches("[a-f0-9]{64}"))
    val prefix = s"seal/$exchange/"
    statement(db, "select item,payload,digest from ha_artifacts where run_id=? and item like ?",
      Seq(id, prefix + "%")) { p =>
      p.setFetchSize(32)
      val rows = p.executeQuery()
      val result = Map.newBuilder[Int, String]
      while (rows.next()) {
        val first = rows.getString(1).stripPrefix(prefix).toInt
        val value = RunStore.unpack(rows.getString(2))
        require(Digest(value) == rows.getString(3) && rows.getString(1) == prefix + first,
          "Invalid range seal")
        result += first -> value
      }
      result.result()
    }
  }

  /** Create the layout and reserve only its first generation in the same fenced
    * transaction. A racing or repeated call returns None without spending an ID.
    * In that case the caller must load and validate the authoritative layout. */
  private[ha] def reserveLayout(owner: Owner, exchange: String, value: String): Option[Int] = {
    require(exchange.matches("[a-f0-9]{64}"))
    val item = s"layout/$exchange"
    if (postgres) {
      val packed = RunStore.pack(value)
      val digest = Digest(value)
      // The locked run cannot disappear. Only a new layout feeds the
      // generation UPDATE. Both effects commit or fail as one statement.
      single { db =>
        val (valid, created, reserved) = one(db, fence("update") + """,
          saved as (insert into ha_artifacts (run_id,item,payload,digest)
            select run_id,?,?,? from live on conflict (run_id,item) do nothing returning run_id),
          reserved as (update ha_runs r set next_shuffle=r.next_shuffle+1
            from saved where r.run_id=saved.run_id returning r.next_shuffle-1 as shuffle)
          select exists(select 1 from live),exists(select 1 from saved),
            (select shuffle from reserved)""", id, owner.term, owner.token, item, packed, digest) { r =>
          (r.getBoolean(1), r.getBoolean(2), Option(r.getObject(3)).map(_ => r.getInt(3)))
        }.get
        if (!valid) throw new Fenced
        require(created == reserved.isDefined, "Incomplete layout reservation")
        reserved
      }
    } else owned(owner) { db =>
      if (get(db, item).isDefined) None
      else {
        insert(db, item, value)
        Some(nextId(db))
      }
    }
  }

  private def nextId(db: Connection): Int = {
    val n = one(db, "select next_shuffle from ha_runs where run_id=?", id)(_.getInt(1)).get
    update(db, "update ha_runs set next_shuffle=? where run_id=?", Math.addExact(n, 1), id)
    n
  }

  def allocate(owner: Owner): Int =
    if (postgres) single { db =>
      one(db, fence("update") + """
        update ha_runs r set next_shuffle=r.next_shuffle+1
        from live where r.run_id=live.run_id returning r.next_shuffle-1""",
        id, owner.term, owner.token)(_.getInt(1)).getOrElse(throw new Fenced)
    } else owned(owner)(nextId)

  private def get(db: Connection, key: String): Option[String] =
    one(db, "select payload,digest from ha_artifacts where run_id=? and item=?", id, key) { rs =>
      val value = RunStore.unpack(rs.getString(1))
      require(Digest(value) == rs.getString(2), s"Corrupt artifact $key")
      value
    }

  def read(key: String): Option[String] = single(get(_, key))

  /** One statement snapshot for pruning a retry plan. Only fetch the layout
    * payload here. Seal locations and proofs can dwarf the rest of the plan. */
  private[ha] def exchangeIndex(exchange: String): (Option[String], Set[Int]) = single { db =>
    require(exchange.matches("[a-f0-9]{64}"))
    val layout = s"layout/$exchange"
    val prefix = s"seal/$exchange/"
    statement(db, """select item,payload,digest from ha_artifacts where run_id=? and item=?
      union all select item,null,null from ha_artifacts where run_id=? and item like ?""",
      Seq(id, layout, id, prefix + "%")) { p =>
      val rows = p.executeQuery()
      val starts = Set.newBuilder[Int]
      var saved = Option.empty[String]
      while (rows.next()) {
        val key = rows.getString(1)
        if (key == layout) {
          val value = RunStore.unpack(rows.getString(2))
          require(Digest(value) == rows.getString(3), s"Corrupt artifact $layout")
          saved = Some(value)
        } else {
          val first = key.stripPrefix(prefix).toInt
          require(first >= 0 && key == prefix + first, "Invalid range index")
          starts += first
        }
      }
      saved -> starts.result()
    }
  }

  def sealedStarts(exchange: String): Set[Int] = exchangeIndex(exchange)._2

  private def insert(db: Connection, key: String, value: String): Unit =
    get(db, key) match {
      case Some(previous) => require(previous == value, s"Conflicting value for $key")
      case None => update(db, "insert into ha_artifacts values (?,?,?,?)", id, key, RunStore.pack(value), Digest(value))
    }

  /** Only the first successful insert may dispatch a prefetch. A lost response
    * leaves an allocated, unpublished id. A subsequent attempt must never
    * infer ownership of that id merely from the presence of the layout.
    */
  private[ha] def reservePlan(owner: Owner, step: String, replay: String,
      roots: String, exchange: String, layout: String): Option[Int] = {
    require(owner.term == 1 && exchange.matches("[a-f0-9]{64}"))
    val descriptor = s"layout/$exchange"
    val entries = Vector(s"replay/$step" -> replay, s"roots/$step" -> roots, descriptor -> layout)
    def reconcile(): Option[Int] = owned(owner) { db =>
      val exists = get(db, descriptor).isDefined
      entries.foreach { case (key, value) => insert(db, key, value) }
      if (exists) None else Some(nextId(db))
    }
    if (!postgres) reconcile()
    else {
      val values = entries.flatMap { case (key, value) =>
        Seq(key, RunStore.pack(value), Digest(value))
      }
      var reserved = Option.empty[Int]
      insertOnce { db =>
        reserved = one(db, fence("update") + """,
          saved as (insert into ha_artifacts (run_id,item,payload,digest)
            select run_id,p.item,p.payload,p.digest from live cross join
              (values (?,?,?),(?,?,?),(?,?,?)) as p(item,payload,digest) returning run_id)
          update ha_runs r set next_shuffle=r.next_shuffle+1
          from (select run_id from saved group by run_id having count(*)=3) s
          where r.run_id=s.run_id returning r.next_shuffle-1""",
          (Seq[Any](id, owner.term, owner.token) ++ values): _*)(_.getInt(1))
        if (reserved.isEmpty) throw new Fenced
      } { reserved = reconcile() }
      reserved
    }
  }

  private[ha] def recordPlan(owner: Owner, step: String, replay: String, roots: String): Unit =
    recordPair(owner, s"replay/$step", replay, s"roots/$step", roots)

  /** A single two-row INSERT either pins both values or pins neither. */
  private[ha] def recordPair(owner: Owner, identity: String, replay: String,
      exchanges: String, roots: String): Unit = {
    require(identity != exchanges)
    def reconcile(): Unit = owned(owner) { db =>
      insert(db, identity, replay)
      insert(db, exchanges, roots)
    }
    if (!postgres) reconcile()
    else {
      val items = Seq(identity, RunStore.pack(replay), Digest(replay),
        exchanges, RunStore.pack(roots), Digest(roots))
      insertOnce { db =>
        val count = update(db, fence("update") + """
          insert into ha_artifacts (run_id,item,payload,digest)
            select run_id,p.item,p.payload,p.digest from live
            cross join (values (?,?,?),(?,?,?)) as p(item,payload,digest)""",
          (Seq[Any](id, owner.term, owner.token) ++ items): _*)
        if (count == 0) throw new Fenced
        require(count == 2, "Incomplete plan registration")
      }(reconcile())
    }
  }

  def record(owner: Owner, key: String, value: String): Unit = {
    if (!postgres) owned(owner)(insert(_, key, value))
    else {
      val packed = RunStore.pack(value)
      val digest = Digest(value)
      def save(db: Connection): Boolean =
        one(db, fence("update") + """,
          saved as (insert into ha_artifacts (run_id,item,payload,digest)
            select run_id,?,?,? from live on conflict (run_id,item) do nothing returning run_id)
          select exists(select 1 from saved) from live""",
          id, owner.term, owner.token, key, packed, digest)(_.getBoolean(1)).getOrElse(throw new Fenced)
      def compare(db: Connection): Unit =
        require(get(db, key).contains(value), s"Conflicting value for $key")
      // A first-term conflict made no mutation. Reacquire the fence before
      // comparing the winner, including its digest, in a fresh snapshot.
      // Recovery commonly sees existing items, so retain its original lock.
      if (owner.term == 1 && client.isDefined) {
        if (!single(save)) owned(owner)(compare)
      } else transaction { db =>
        if (!save(db)) compare(db)
      }
    }
  }

  def publish(owner: Owner, step: String, output: String, last: Boolean): Unit = {
    val item = s"output/$step"
    if (!postgres) owned(owner)(db => publish(db, owner, step, output, last))
    else if (!last) record(owner, item, output)
    else {
      val packed = RunStore.pack(output)
      val digest = Digest(output)
      insertOnce { db =>
        val done = one(db, fence("update") + s""",
          finished as (update ha_attempts a set ended=$clockMs,reason='succeeded' from live
            where a.run_id=live.run_id and a.term=live.term and a.ended=0 returning a.run_id),
          saved as (insert into ha_artifacts (run_id,item,payload,digest)
            select run_id,?,?,? from finished returning run_id),
          published as (update ha_runs r set state='SUCCEEDED',owner='',deadline=0 from saved
            where r.run_id=saved.run_id returning r.run_id)
          select exists(select 1 from published) from live""",
          id, owner.term, owner.token, item, packed, digest)(_.getBoolean(1))
        require(done.getOrElse(throw new Fenced), "Missing or closed journal attempt")
      } {
        owned(owner)(db => publish(db, owner, step, output, last))
      }
    }
  }

  private def publish(db: Connection, owner: Owner, step: String, output: String, last: Boolean): Unit = {
    insert(db, s"output/$step", output)
    if (last) {
      finish(db, owner.term, "succeeded")
      update(db, "update ha_runs set state='SUCCEEDED',owner='',deadline=0 where run_id=?", id)
    }
  }

  private[ha] def publishResult(owner: Owner, domain: String, pages: Int, value: String): Unit = {
    require(pages >= 0)
    if (postgres) {
      // Do all compression before taking the owner lock. Every dependent write
      // consumes the preceding RETURNING row. A missing row rolls back the chain.
      // Include the first reader lease with nonempty results. Immediate fetches
      // still check domain, expiry and cursor but no longer have to write WAL.
      val packed = RunStore.pack(value)
      val digest = Digest(value)
      transaction { db =>
        val (live, published) = one(db, fence("update") + s""",
          ready as (update ha_operations o set page_count=?,
            reader_until=case when ? > 0 then $clockMs+125000 else 0 end from live
            where o.run_id=live.run_id and o.domain_hash=? and o.page_count=-1 and not o.expired
            returning o.run_id),
          saved as (insert into ha_artifacts (run_id,item,payload,digest)
            select run_id,'output/arrow',?,? from ready returning run_id),
          finished as (update ha_attempts a set ended=$clockMs,reason='succeeded' from saved
            where a.run_id=saved.run_id and a.term=? and a.ended=0 returning a.run_id),
          published as (update ha_runs r set state='SUCCEEDED',owner='',deadline=0 from finished
            where r.run_id=finished.run_id returning r.run_id)
          select exists(select 1 from live),exists(select 1 from published)""",
          id, owner.term, owner.token, pages, pages, domain, packed, digest, owner.term)(
          r => r.getBoolean(1) -> r.getBoolean(2)).get
        if (!live) throw new Fenced
        require(published, "Operation is unavailable")
      }
    } else owned(owner) { db =>
      require(update(db, """update ha_operations set page_count=?
        where run_id=? and domain_hash=? and page_count=-1 and not expired""",
        pages, id, domain) == 1, "Operation is unavailable")
      publish(db, owner, "arrow", value, last = true)
    }
  }

  private[ha] def registered(domain: String): String = transaction { db =>
    one(db, """select ciphertext from ha_operations where run_id=? and domain_hash=?
      and ciphertext<>'' and not expired""", id, domain)(_.getString(1)).getOrElse(
      throw new IllegalArgumentException("Unknown operation"))
  }

  // Entire-page acknowledgement only. A lost reply can repeat any already
  // acknowledged index. A gap or a page beyond EOF can never advance the cursor.
  private[ha] def cursor(domain: String, ack: Option[Int]): Int = transaction { db =>
    if (postgres && ack.isDefined) {
      // Lock even for duplicates so a concurrent expiration cannot reopen a
      // cursor. Duplicate ACKs never rewrite the (potentially large) row.
      val index = ack.get
      require(index >= 0, "Invalid acknowledgement")
      one(db, """with current_page as materialized (
          select run_id,next_page from ha_operations
          where run_id=? and domain_hash=? and not expired and page_count>? and next_page>=?
          for update),
        advanced as (update ha_operations o set next_page=c.next_page+1 from current_page c
          where o.run_id=c.run_id and c.next_page=? returning o.next_page)
        select coalesce((select next_page from advanced),c.next_page) from current_page c""",
        id, domain, index, index, index)(_.getInt(1)).getOrElse(
        throw new IllegalArgumentException("Invalid acknowledgement"))
    } else {
      val lock = if (ack.isDefined) " for update" else ""
      val (next, pages) = one(db, """select next_page,page_count from ha_operations
        where run_id=? and domain_hash=? and page_count>=0 and not expired""" + lock,
        id, domain)(r => (r.getInt(1), r.getInt(2))).getOrElse(
        throw new IllegalArgumentException("No published result"))
      ack.foreach(i => require(i >= 0 && i <= next && i < pages, "Invalid acknowledgement"))
      if (ack.contains(next)) {
        require(update(db, "update ha_operations set next_page=? where run_id=? and next_page=?",
          next + 1, id, next) == 1)
        next + 1
      } else next
    }
  }

  // A fetch checks its local elapsed time against 60 seconds. Reserve at
  // least that much on the database clock without holding a connection over S3.
  private[ha] def resultLocation(domain: String, pin: Boolean): (String, Long, Int) = transaction { db =>
    val clock = if (postgres) clockMs else "cast(extract(epoch from current_timestamp)*1000 as bigint)"
    val (app, term, remaining, next) = one(db, s"""select r.application,r.term,o.reader_until - $clock,o.next_page
      from ha_runs r join ha_operations o on o.run_id=r.run_id
      where r.run_id=? and r.state='SUCCEEDED' and o.domain_hash=? and not o.expired
      and o.page_count>=0""", id, domain)(r => (r.getString(1), r.getLong(2), r.getLong(3), r.getInt(4)))
      .getOrElse(throw new IllegalArgumentException("No published result"))
    if (pin && remaining < 65000L) {
      require(update(db, s"""update ha_operations set reader_until=greatest(reader_until,$clock+125000)
        where run_id=? and not expired""", id) == 1, "Result expired")
    }
    (app, term, next)
  }

  private[ha] def retireResult(domain: String, retentionMs: Long): String = transaction { db =>
    val app = retired(db, retentionMs)
    require(update(db, """update ha_operations set expired=true,ciphertext=''
      where run_id=? and domain_hash=? and reader_until<=?""", id, domain, now(db)) == 1,
      "Result is in use or unavailable")
    update(db, "delete from ha_artifacts where run_id=? and item='output/arrow'", id)
    app
  }

  private[ha] def due(domain: String, retentionMs: Long, limit: Int): Vector[String] = transaction { db =>
    require(limit >= 1 && limit <= 1000)
    val time = now(db)
    statement(db, """select o.run_id from ha_operations o join ha_runs r on o.run_id=r.run_id
      join ha_attempts a on a.run_id=r.run_id and a.term=r.term
      where o.domain_hash=? and a.ended>0 and a.ended<=? and o.reader_until<=?
      and r.state in ('SUCCEEDED','CANCELLED','FAILED')
      order by a.ended,o.run_id limit ?""", Seq(domain, time - retentionMs, time, limit)) { p =>
      val out = Vector.newBuilder[String]
      val rows = p.executeQuery()
      while (rows.next()) out += rows.getString(1)
      out.result()
    }
  }

  private[ha] def forgetResult(domain: String): Unit = transaction { db =>
    if (update(db, "delete from ha_operations where run_id=? and domain_hash=? and expired", id, domain) == 1) {
      // A completed operation needs only the run tombstone for request deduplication.
      update(db, "delete from ha_attempts where run_id=?", id)
      update(db, "delete from ha_artifacts where run_id=?", id)
    }
  }

  def invalidate(owner: Owner, key: String, digest: String, strict: Boolean): Boolean = owned(owner) { db =>
    require(key.startsWith("seal/"))
    val matches = get(db, key).exists(value => Digest(value) == digest)
    if (matches && strict) {
      update(db, "insert into ha_quarantine values (?,?,?)", id, key, digest)
      finish(db, owner.term, "replay_blocked")
      update(db, "update ha_runs set state='REPLAY_BLOCKED',owner='',deadline=0 where run_id=?", id)
    } else if (matches) {
      update(db, "delete from ha_artifacts where run_id=? and item=? and digest=?", id, key, digest)
    }
    matches
  }
}

object RunStore {
  private val prefix = "zstd:"
  private[ha] def pack(value: String): String = {
    if (value.length < 2048 && !value.startsWith(prefix)) return value
    val bytes = value.getBytes(UTF_8)
    require(bytes.length <= 256 * 1024 * 1024, "Artifact too large")
    val encoded = java.util.Base64.getEncoder.encodeToString(
      com.github.luben.zstd.Zstd.compress(bytes, 1))
    val packed = s"$prefix${bytes.length}:$encoded"
    if (packed.length < value.length || value.startsWith(prefix)) packed else value
  }
  private[ha] def unpack(value: String): String = {
    if (!value.startsWith(prefix)) return value
    val end = value.indexOf(':', prefix.length)
    val length = value.substring(prefix.length, end).toInt
    require(length > 0 && length <= 256 * 1024 * 1024)
    val bytes = java.util.Base64.getDecoder.decode(value.substring(end + 1))
    new String(com.github.luben.zstd.Zstd.decompress(bytes, length), UTF_8)
  }

  private[ha] def use[R <: AutoCloseable, A](resource: R)(body: R => A): A = {
    var error: Throwable = null
    try body(resource)
    catch { case t: Throwable => error = t; throw t }
    finally if (error == null) resource.close() else preserve(error)(resource.close())
  }

  private[ha] def preserve(primary: Throwable)(cleanup: => Unit): Unit =
    try cleanup catch {
      case scala.util.control.NonFatal(other) if other ne primary => primary.addSuppressed(other)
      case same: Throwable if same eq primary => ()
    }
}
