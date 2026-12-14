package org.apache.spark.sql.ha

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, SQLException}
import java.util.{Properties, UUID}
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}

object Digest {
  def apply(value: String): String =
    MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8)).map("%02x".format(_)).mkString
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

  private val pool = if (postgres && sharedPool.isEmpty) {
    val c = new HikariConfig()
    c.setJdbcUrl(url)
    c.setDataSourceProperties(properties)
    c.setMaximumPoolSize(5)
    c.setMinimumIdle(0)
    c.setConnectionTimeout(5000)
    c.setValidationTimeout(2000)
    c.addDataSourceProperty("connectTimeout", "5")
    c.addDataSourceProperty("socketTimeout", "15")
    c.addDataSourceProperty("tcpKeepAlive", "true")
    c.addDataSourceProperty("ApplicationName", "batch-ha")
    Some(new HikariDataSource(c))
  } else None
  def close(): Unit = pool.foreach(_.close())

  private def transaction[A](action: Connection => A): A = {
    val db = sharedPool.orElse(pool).map(_.getConnection)
      .getOrElse(DriverManager.getConnection(url, properties))
    var error: Throwable = null
    try {
      db.setAutoCommit(false)
      if (postgres) {
        update(db, "set local lock_timeout = '4s'")
        update(db, "set local statement_timeout = '12s'")
      }
      val result = action(db)
      db.commit()
      result
    } catch {
      case t: Throwable =>
        error = t
        RunStore.preserve(t)(db.rollback())
        throw t
    } finally if (error == null) db.close() else RunStore.preserve(error)(db.close())
  }

  private def statement[A](db: Connection, sql: String, args: Seq[Any])(f: PreparedStatement => A): A = {
    val p = db.prepareStatement(sql)
    var error: Throwable = null
    try {
      args.zipWithIndex.foreach { case (v, n) => p.setObject(n + 1, v) }
      f(p)
    } catch {
      case t: Throwable => error = t; throw t
    } finally if (error == null) p.close() else RunStore.preserve(error)(p.close())
  }
  private def update(db: Connection, sql: String, args: Any*): Int =
    statement(db, sql, args)(_.executeUpdate())

  private def one[A](db: Connection, sql: String, args: Any*)(read: ResultSet => A): Option[A] =
    statement(db, sql, args) { p =>
      val rs = p.executeQuery()
      if (rs.next()) Some(read(rs)) else None
    }

  private def now(db: Connection): Long = {
    val clock = if (postgres) "clock_timestamp()" else "current_timestamp"
    one(db, s"select $clock")(_.getTimestamp(1).getTime).get
  }

  def init(request: String): Unit = {
    transaction { db =>
      // Two supervisors can be the first clients of an empty PostgreSQL database.
      // Serialize catalog creation as IF NOT EXISTS alone can race in pg_type.
      if (postgres) one(db, "select pg_advisory_xact_lock(427738, 1)")(_ => ())
      update(db, """create table if not exists ha_runs (
        run_id varchar(100) primary key, request_hash varchar(64) not null,
        state varchar(24) not null, term bigint not null, owner varchar(64) not null,
        deadline bigint not null, application varchar(64) not null, next_shuffle int not null)""")
      update(db, """create table if not exists ha_artifacts (
        run_id varchar(100) not null, item varchar(200) not null, payload text not null,
        digest varchar(64) not null, primary key(run_id,item))""")
      if (postgres) update(db, """create index if not exists ha_artifact_prefix
        on ha_artifacts (run_id, item varchar_pattern_ops)""")
      update(db, """create table if not exists ha_attempts (
        run_id varchar(100) not null, term bigint not null, started bigint not null,
        heartbeat bigint not null default 0, progress bigint not null default 0,
        ended bigint not null default 0, app varchar(256) not null default '',
        reason varchar(80) not null default '', produced bigint not null default 0,
        reused bigint not null default 0, stored_bytes bigint not null default 0,
        primary key(run_id,term))""")
      update(db, """create table if not exists ha_quarantine (
        run_id varchar(100) primary key, item varchar(200) not null, digest varchar(64) not null)""")

    }
    try transaction { db =>
      update(db, "insert into ha_runs values (?,?,'READY',0,'',0,?,1)" +
        (if (postgres) " on conflict (run_id) do nothing" else ""),
        id, request, "ha" + UUID.randomUUID.toString.replace("-", ""))
    } catch { case ex: SQLException if ex.getSQLState == "23505" => () }
    verify(request)
  }

  def verify(request: String): Unit = transaction { db =>
    require(one(db, "select request_hash from ha_runs where run_id=?", id)(_.getString(1))
      .contains(request), s"Unknown run $id or different request")
  }

  private def run(db: Connection, lock: Boolean): Run = {
    val suffix = if (lock) " for update" else ""
    one(db, "select state,term,owner,deadline,application from ha_runs where run_id=?" + suffix, id) {
      rs => Run(rs.getString(1), rs.getLong(2), rs.getString(3), rs.getLong(4), rs.getString(5))
    }.getOrElse(throw new IllegalArgumentException(s"Unknown run $id"))
  }

  def status: Run = transaction(run(_, lock = false))

  def claim(leaseMs: Long, maxAttempts: Int): Option[Owner] = transaction { db =>
    val r = run(db, lock = true)
    val time = now(db)
    if (r.state == "READY" || (r.state == "RUNNING" && r.deadline <= time)) {
      if (r.state == "RUNNING") finish(db, r.term, "lease_expired")
      if (r.term >= maxAttempts && !get(db, s"reconcile/${r.term}").contains(IcebergAppend.Intent)) {
        update(db, "update ha_runs set state='FAILED' where run_id=?", id)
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

  private def owned[A](owner: Owner)(f: Connection => A): A = transaction { db =>
    val r = run(db, lock = true)
    if (r.state != "RUNNING" || r.term != owner.term || r.owner != owner.token ||
        r.deadline <= now(db)) throw new Fenced
    f(db)
  }

  def renew(owner: Owner, leaseMs: Long): Unit = owned(owner) { db =>
    update(db, "update ha_runs set deadline=? where run_id=?", now(db) + leaseMs, id)
  }

  private def finish(db: Connection, term: Long, reason: String): Unit = {
    update(db, """update ha_attempts set ended=?, reason=?
      where run_id=? and term=? and ended=0""", now(db), reason, id, term)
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
    update(db, "delete from ha_artifacts where run_id=? and item not like 'output/%'", id)
    update(db, "delete from ha_quarantine where run_id=?", id)
    update(db, "delete from ha_attempts where run_id=? and term < ?", id, run(db, lock = false).term)
  }

  private def retired(db: Connection, retentionMs: Long): String = {
    val r = run(db, lock = true)
    require(Set("FAILED", "CANCELLED", "SUCCEEDED")(r.state), "Cannot clean a resumable run")
    require(r.state == "SUCCEEDED" || get(db, IcebergAppend.Intent).isEmpty,
      "Reconcile a pending Iceberg publication before GC")
    val all = attempts(db, None)
    require(all.forall(a => a.ended > 0 && now(db) - a.ended >= retentionMs),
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

  def cancel(): Unit = transaction { db =>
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

  def seal(owner: Owner, key: String, value: String, maps: Int, bytes: Long): Unit =
    owned(owner) { db =>
      require(key.startsWith("seal/") && maps > 0 && bytes >= 0)
      if (get(db, key).isEmpty) update(db, """update ha_attempts set produced=produced+?,
        stored_bytes=stored_bytes+? where run_id=? and term=?""", maps, bytes, id, owner.term)
      insert(db, key, value)
    }

  def allocate(owner: Owner): Int = owned(owner) { db =>
    val n = one(db, "select next_shuffle from ha_runs where run_id=?", id)(_.getInt(1)).get
    update(db, "update ha_runs set next_shuffle=? where run_id=?", Math.addExact(n, 1), id)
    n
  }

  private def get(db: Connection, key: String): Option[String] =
    one(db, "select payload,digest from ha_artifacts where run_id=? and item=?", id, key) { rs =>
      val value = RunStore.unpack(rs.getString(1))
      require(Digest(value) == rs.getString(2), s"Corrupt artifact $key")
      value
    }

  def read(key: String): Option[String] = transaction(get(_, key))

  def sealedStarts(exchange: String): Set[Int] = transaction { db =>
    require(exchange.matches("[a-f0-9]{64}"))
    val prefix = s"seal/$exchange/"
    statement(db, "select item from ha_artifacts where run_id=? and item like ?",
      Seq(id, prefix + "%")) { p =>
      val rows = p.executeQuery()
      val ids = Set.newBuilder[Int]
      while (rows.next()) ids += rows.getString(1).stripPrefix(prefix).toInt
      ids.result()
    }
  }

  private def insert(db: Connection, key: String, value: String): Unit =
    get(db, key) match {
      case Some(previous) => require(previous == value, s"Conflicting value for $key")
      case None => update(db, "insert into ha_artifacts values (?,?,?,?)", id, key, RunStore.pack(value), Digest(value))
    }

  def record(owner: Owner, key: String, value: String): Unit = owned(owner)(insert(_, key, value))

  def publish(owner: Owner, step: String, output: String, last: Boolean): Unit = owned(owner) { db =>
    insert(db, s"output/$step", output)
    if (last) {
      finish(db, owner.term, "succeeded")
      update(db, "update ha_runs set state='SUCCEEDED',owner='',deadline=0 where run_id=?", id)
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

  private[ha] def preserve(primary: Throwable)(cleanup: => Unit): Unit =
    try cleanup catch {
      case scala.util.control.NonFatal(other) if other ne primary => primary.addSuppressed(other)
      case same: Throwable if same eq primary => ()
    }
}
