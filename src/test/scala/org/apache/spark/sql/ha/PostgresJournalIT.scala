package org.apache.spark.sql.ha

import java.util.{Properties, UUID}
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.util.Try

/** Runs only with the disposable PostgreSQL instance in bin/integration-test. */
object PostgresJournalIT {
  def main(args: Array[String]): Unit = {
    val (url, admin) = JournalMigrations.settings
    require(url.startsWith("jdbc:postgresql://127.0.0.1:"))
    val role = "runtime_" + UUID.randomUUID().toString.replace("-", "")
    val password = UUID.randomUUID().toString
    RunStore.use(java.sql.DriverManager.getConnection(url, admin)) { db =>
      RunStore.use(db.createStatement()) { stmt =>
        stmt.execute(s"create role $role login password '$password'")
        stmt.execute("revoke create on schema public from public")
        stmt.execute(s"grant usage on schema public to $role")
        stmt.execute(s"grant select on ha_schema_versions to $role")
        stmt.execute(s"grant select,insert,update,delete on ha_runs,ha_attempts,ha_quarantine,ha_artifacts,ha_operations to $role")
      }
    }
    val props = new Properties
    props.setProperty("user", role)
    props.setProperty("password", password)
    def handle(id: String) = new RunStore(url, id, props)
    val workers = Executors.newFixedThreadPool(16)
    try {
      val start = System.nanoTime()
      val trials = (1 to 256).map(i => workers.submit(new Callable[Long] {
        def call(): Long = {
          val db = handle("load" + i)
          try {
            val before = System.nanoTime()
            val owner = db.admit("request", 60000L, 2).get
            val latency = System.nanoTime() - before
            db.publish(owner, "done", "ok", last = true)
            latency
          } finally db.close()
        }
      }))
      val times = trials.map(_.get(60, TimeUnit.SECONDS)).sorted
      val elapsed = (System.nanoTime() - start) / 1e9
      val report = Seq(50,95,99).map(p => s"p${p}_us=${times((p * times.size - 1) / 100) / 1000}")
      println(s"JOURNAL admissions=${times.size} concurrency=16 " + report.mkString(" ") +
        s" published_per_second=${times.size / elapsed}")
      val db = handle("shared")
      val attempts = (1 to 16).map(_ => workers.submit(new Callable[Option[Owner]] {
        def call(): Option[Owner] = db.admit("same", 60000, 3)
      })).flatMap(_.get(15, TimeUnit.SECONDS))
      require(attempts.size == 1)
      val owner = attempts.head
      val exchange = Digest("range")
      val seals = (0 until 256).map(i => workers.submit(new Callable[Unit] {
        def call(): Unit = db.seal(owner, s"seal/$exchange/${i % 128}", "a" * 3000, 2, 10)
      }))
      seals.foreach(_.get(30, TimeUnit.SECONDS))
      require(db.history.head.produced == 256 && db.history.head.storedBytes == 1280)
      require(db.readSeals(exchange).size == 128)
      require(Try(db.seal(owner, s"seal/$exchange/0", "other", 2, 10)).failed.get
        .isInstanceOf[IllegalArgumentException])
      db.renew(owner, 60000)
      db.retry(owner)
      val replacement = db.admit("same", 60000, 3).get
      require(Try(db.seal(owner, s"seal/$exchange/256", "stale", 2, 10)).failed.get.isInstanceOf[Fenced])
      db.publish(replacement, "done", "ok", last = true)
      require(db.admit("same", 60000, 3).isEmpty)
      require(db.read("output/done").contains("ok"))
      db.close()

      val op = handle("cursor")
      val scope = Digest("server policy")
      val register = Some(scope -> "encrypted")
      val term = op.admission("statement", 60000, 2, register).get
      require(op.registered(scope) == "encrypted")
      require(Try(op.registered("other")).isFailure)
      PostgresCommitLoss(url, props, op.id)(_.publishResult(term, scope, 2, "immutable"))
      // Retry on a fresh connection. Neither the operation nor its result can be replaced.
      require(op.admission("statement", 60000, 2, register).isEmpty)
      require(op.read("output/arrow").contains("immutable") && op.history.size == 1)
      require(Try(op.cursor(scope, Some(1))).isFailure)
      val acks = (1 to 16).map(_ => workers.submit(new Callable[Int] {
        override def call(): Int = op.cursor(scope, Some(0))
      }))
      require(acks.forall(_.get(15, TimeUnit.SECONDS) == 1))
      require(op.resultLocation(scope, pin = true)._3 == 1)
      require(Try(op.retireResult(scope, 0)).isFailure)
      require(!op.due(scope, 0, 10).contains(op.id))
      require(op.cursor(scope, Some(1)) == 2)
      require(Try(op.cursor(scope, Some(2))).isFailure)
      op.close()
      println("JOURNAL lost COMMIT reply, one publication, 16 concurrent ACKs and reader pin verified")
    } finally workers.shutdownNow()
  }
}
