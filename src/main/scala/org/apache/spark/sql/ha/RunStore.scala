package org.apache.spark.sql.ha

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, SQLException}
import java.util.{Properties, UUID}

object Digest {
  def apply(value: String): String =
    MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8)).map("%02x".format(_)).mkString
}

case class Owner(term: Long, token: String)
case class Run(state: String, term: Long, owner: String, deadline: Long, application: String)
class Fenced extends IllegalStateException("Driver ownership expired or was revoked")

/** One short transaction per decision. No Spark calls or network file reads under the row lock. */
final class RunStore(url: String, val id: String, properties: Properties = new Properties) {
  require(id.matches("[A-Za-z0-9_-]{1,100}"), "Invalid run ID")
  require(url.startsWith("jdbc:postgresql:") || url.startsWith("jdbc:h2:"))
  private val postgres = url.startsWith("jdbc:postgresql:")

  private def transaction[A](action: Connection => A): A = {
    val db = DriverManager.getConnection(url, properties)
    try {
      db.setAutoCommit(false)
      val result = action(db)
      db.commit()
      result
    } catch {
      case t: Throwable => db.rollback(); throw t
    } finally db.close()
  }

  private def statement[A](db: Connection, sql: String, args: Seq[Any])(f: PreparedStatement => A): A = {
    val p = db.prepareStatement(sql)
    try {
      args.zipWithIndex.foreach { case (v, n) => p.setObject(n + 1, v) }
      f(p)
    } finally p.close()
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
    }
    try transaction { db =>
      update(db, "insert into ha_runs values (?,?,'READY',0,'',0,?,1)",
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
      if (r.term >= maxAttempts) {
        update(db, "update ha_runs set state='FAILED' where run_id=?", id)
        None
      } else {
        val next = Owner(r.term + 1, UUID.randomUUID.toString)
        update(db, "update ha_runs set state='RUNNING',term=?,owner=?,deadline=? where run_id=?",
          next.term, next.token, time + leaseMs, id)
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

  def retry(owner: Owner): Unit = owned(owner) { db =>
    update(db, "update ha_runs set state='READY', deadline=0 where run_id=?", id)
  }

  def cancel(): Unit = transaction { db =>
    update(db, """update ha_runs set state='CANCELLED' where run_id=?
      and state in ('READY','RUNNING','REPLAY_BLOCKED')""", id)
  }

  def allowReplay(): Unit = transaction { db =>
    require(update(db, """update ha_runs set state='READY',deadline=0 where run_id=?
      and state='REPLAY_BLOCKED'""", id) == 1, "No blocked replay for this run")
  }

  def allocate(owner: Owner): Int = owned(owner) { db =>
    val n = one(db, "select next_shuffle from ha_runs where run_id=?", id)(_.getInt(1)).get
    update(db, "update ha_runs set next_shuffle=? where run_id=?", Math.addExact(n, 1), id)
    n
  }

  private def get(db: Connection, key: String): Option[String] =
    one(db, "select payload,digest from ha_artifacts where run_id=? and item=?", id, key) { rs =>
      val value = rs.getString(1)
      require(Digest(value) == rs.getString(2), s"Corrupt artifact $key")
      value
    }

  def read(key: String): Option[String] = transaction(get(_, key))

  private def insert(db: Connection, key: String, value: String): Unit =
    get(db, key) match {
      case Some(previous) => require(previous == value, s"Conflicting value for $key")
      case None => update(db, "insert into ha_artifacts values (?,?,?,?)", id, key, value, Digest(value))
    }

  def record(owner: Owner, key: String, value: String): Unit = owned(owner)(insert(_, key, value))

  def publish(owner: Owner, step: String, output: String, last: Boolean): Unit = owned(owner) { db =>
    insert(db, s"output/$step", output)
    if (last) update(db, "update ha_runs set state='SUCCEEDED' where run_id=?", id)
  }

  def invalidate(owner: Owner, key: String, digest: String, strict: Boolean): Boolean = owned(owner) { db =>
    require(key.startsWith("seal/"))
    val deleted = update(db, "delete from ha_artifacts where run_id=? and item=? and digest=?",
      id, key, digest) == 1
    if (deleted && strict) {
      update(db, "update ha_runs set state='REPLAY_BLOCKED' where run_id=?", id)
    }
    deleted
  }
}
