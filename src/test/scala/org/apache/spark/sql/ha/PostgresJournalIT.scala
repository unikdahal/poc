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
        stmt.execute(s"grant select,insert,update on ha_runs to $role")
        stmt.execute(s"grant select,insert,update,delete on ha_attempts,ha_quarantine,ha_artifacts,ha_operations to $role")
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
      val registered = handle("fresh_pins")
      try {
        val first = registered.admission("registered", 60000, 2, Some(Digest("domain") -> "")).get
        require(!registered.takeFreshOperation(first.copy(term = 2)))
        require(registered.takeFreshOperation(first) && !registered.takeFreshOperation(first))
        registered.recordPair(first, "iceberg/a", "pin", "iceberg-inputs/result", "set")
        registered.recordPair(first, "iceberg/a", "pin", "iceberg-inputs/result", "set")
        require(Try(registered.recordPair(first, "iceberg/b", "pin", "iceberg-inputs/result", "changed")).isFailure)
        require(registered.read("iceberg/b").isEmpty)
        val fixed = Digest("fixed")
        def reserve(db: RunStore, step: String, exchange: String, value: String = "maps") =
          db.reservePlan(first, step, "semantics", "roots", exchange, value)
        val reservations = (1 to 16).map(_ => workers.submit(new Callable[Option[Int]] {
          def call(): Option[Int] = reserve(registered, "fixed", fixed)
        })).flatMap(_.get(15, TimeUnit.SECONDS))
        require(reservations == Seq(1))
        require(Try(reserve(registered, "conflict", fixed, "different")).isFailure)
        require(registered.read("roots/conflict").isEmpty && registered.read("replay/conflict").isEmpty)
        val lost = Digest("lost")
        PostgresCommitLoss(url, props, registered.id)(db => { reserve(db, "lost", lost); () })
        require(registered.read(s"layout/$lost").contains("maps") &&
          registered.read("roots/lost").contains("roots") &&
          registered.read("replay/lost").contains("semantics"))
        require(reserve(registered, "lost", lost).isEmpty && registered.allocate(first) == 3)
        registered.retry(first)
        require(Try(reserve(registered, "late", Digest("late"))).failed.get.isInstanceOf[Fenced])
        require(registered.read("replay/late").isEmpty)
        val next = registered.admission("registered", 60000, 2, Some(Digest("domain") -> "")).get
        require(!registered.takeFreshOperation(next))
        require(Try(registered.recordPair(first, "iceberg/c", "pin", "new", "set")).failed.get.isInstanceOf[Fenced])
        registered.publish(next, "done", "ok", last = true)
      } finally registered.close()
      val db = handle("shared")
      val attempts = (1 to 16).map(_ => workers.submit(new Callable[Option[Owner]] {
        def call(): Option[Owner] = db.admit("same", 60000, 3)
      })).flatMap(_.get(15, TimeUnit.SECONDS))
      require(attempts.size == 1)
      val owner = attempts.head
      require(db.applicationId == db.status.application)
      val identifiers = (1 to 32).map(_ => workers.submit(new Callable[Int] {
        def call(): Int = db.allocate(owner)
      })).map(_.get(20, TimeUnit.SECONDS))
      require(identifiers.sorted == (1 to 32))
      val key = Digest("reservation")
      val allocations = (1 to 16).map(_ => workers.submit(new Callable[Option[Int]] {
        def call(): Option[Int] = db.reserveLayout(owner, key, "physical")
      })).flatMap(_.get(20, TimeUnit.SECONDS))
      require(allocations == Seq(33) && db.read(s"layout/$key").contains("physical"))
      require(db.reserveLayout(owner, key, "other").isEmpty)
      require(db.read(s"layout/$key").contains("physical"))
      val pins = (1 to 16).map(i => workers.submit(new Callable[Boolean] {
        def call(): Boolean = try {
          db.record(owner, "roots/contended", (i % 2).toString)
          true
        } catch {
          case conflict: IllegalArgumentException if conflict.getMessage.contains("Conflicting value") => false
        }
      }))
      val pinned = pins.map(_.get(15, TimeUnit.SECONDS))
      val winner = db.read("roots/contended").get
      require(pinned.count(identity) == 8)
      require(pinned.zipWithIndex.forall { case (ok, i) => ok == (((i + 1) % 2).toString == winner) })
      db.record(owner, "roots/test", "immutable")
      db.record(owner, "roots/test", "immutable")
      require(Try(db.record(owner, "roots/test", "other")).failed.get.isInstanceOf[IllegalArgumentException])
      val plans = (1 to 16).map(i => workers.submit(new Callable[Boolean] {
        def call(): Boolean = try {
          db.recordPlan(owner, "raced", "query" + (i % 2), "keys" + (i % 2))
          true
        } catch {
          case e: IllegalArgumentException if e.getMessage.contains("Conflicting value") => false
        }
      })).map(_.get(15, TimeUnit.SECONDS))
      val chosen = db.read("replay/raced").get.last
      require(plans.count(identity) == 8 && db.read("roots/raced").contains("keys" + chosen))
      db.record(owner, "roots/partial", "existing")
      require(Try(db.recordPlan(owner, "partial", "lost", "new")).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(db.read("replay/partial").isEmpty && db.read("roots/partial").contains("existing"))
      db.record(owner, "replay/old", "existing")
      require(Try(db.recordPlan(owner, "old", "different", "lost")).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(db.read("roots/old").isEmpty && db.read("replay/old").contains("existing"))
      db.recordPlan(owner, "old", "existing", "matched")
      require(db.read("replay/old").contains("existing") && db.read("roots/old").contains("matched"))
      PostgresCommitLoss(url, props, db.id)(_.recordPlan(owner, "detached", "same", "sameRoots"))
      require(db.read("replay/detached").contains("same") && db.read("roots/detached").contains("sameRoots"))
      db.recordPlan(owner, "detached", "same", "sameRoots")
      val exchange = Digest("range")
      val seals = (0 until 256).map(i => workers.submit(new Callable[Unit] {
        def call(): Unit = db.seal(owner, s"seal/$exchange/${i % 128}", "a" * 3000, 2, 10)
      }))
      seals.foreach(_.get(30, TimeUnit.SECONDS))
      require(db.history.head.produced == 256 && db.history.head.storedBytes == 1280)
      require(db.readSeals(exchange).size == 128)
      db.record(owner, s"layout/$exchange", "physical")
      val (savedLayout, starts) = db.exchangeIndex(exchange)
      require(savedLayout.contains("physical") && starts == (0 until 128).toSet)
      require(Try(db.seal(owner, s"seal/$exchange/0", "other", 2, 10)).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(db.history.head.produced == 256 && db.history.head.storedBytes == 1280)
      db.renew(owner, 60000)
      db.retry(owner)
      val replacement = db.admit("same", 60000, 3).get
      require(Try(db.seal(owner, s"seal/$exchange/256", "stale", 2, 10)).failed.get.isInstanceOf[Fenced])
      require(Try(db.allocate(owner)).failed.get.isInstanceOf[Fenced])
      require(Try(db.recordPlan(owner, "stale", "query", "keys")).failed.get.isInstanceOf[Fenced])
      require(db.read("replay/stale").isEmpty && db.read("roots/stale").isEmpty)
      require(Try(db.record(owner, "roots/test", "immutable")).failed.get.isInstanceOf[Fenced])
      require(Try(db.record(owner, "roots/foreign", "absent")).failed.get.isInstanceOf[Fenced])
      require(db.read("roots/foreign").isEmpty)
      db.record(replacement, "roots/test", "immutable")
      require(Try(db.record(replacement, "roots/test", "changed")).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(Try(db.reserveLayout(owner, Digest("stale"), "stale")).failed.get.isInstanceOf[Fenced])
      require(db.read("layout/" + Digest("stale")).isEmpty)
      require(db.allocate(replacement) == 34)
      db.publish(replacement, "done", "ok", last = false)
      require(Try(db.publish(owner, "done", "ok", last = true)).failed.get.isInstanceOf[Fenced])
      require(Try(db.publish(replacement, "done", "wrong", last = true)).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(db.status.state == "RUNNING" && db.history.last.ended == 0)
      require(db.read("output/done").contains("ok"))
      db.publish(replacement, "done", "ok", last = true)
      require(db.admit("same", 60000, 3).isEmpty)
      require(db.read("output/done").contains("ok"))
      db.close()

      val closed = handle("missing_attempt")
      val abandoned = closed.admit("request", 60000, 1).get
      closed.transaction { connection =>
        RunStore.use(connection.prepareStatement("update ha_attempts set ended=1 where run_id=?")) { stmt =>
          stmt.setString(1, closed.id)
          require(stmt.executeUpdate() == 1)
        }
      }
      val item = s"seal/$exchange/0"
      require(Try(closed.seal(abandoned, item, "discard", 1, 2)).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(Try(closed.publish(abandoned, "result", "discard", last = true)).failed.get
        .isInstanceOf[IllegalArgumentException])
      require(closed.read(item).isEmpty && closed.read("output/result").isEmpty)
      require(closed.status.state == "RUNNING" && closed.history.head.produced == 0)
      closed.close()
      println("JOURNAL partial plans, duplicate counts and closed-attempt rollback verified")

      val op = handle("cursor")
      val scope = Digest("server policy")
      val register = Some(scope -> "encrypted")
      val term = op.admission("statement", 60000, 2, register).get
      val registeredApp = op.applicationId
      require(registeredApp == op.status.application)
      require(op.registered(scope) == "encrypted")
      require(Try(op.registered("other")).isFailure)
      require(Try(op.publishResult(term, Digest("revoked"), 2, "wrong policy")).isFailure)
      require(op.status.state == "RUNNING" && op.read("output/arrow").isEmpty)
      PostgresCommitLoss(url, props, op.id)(_.publishResult(term, scope, 2, "immutable"))
      // Retry on a fresh connection. Neither the operation nor its result can be replaced.
      require(op.admission("statement", 60000, 2, register).isEmpty)
      require(op.read("output/arrow").contains("immutable") && op.history.size == 1)
      // No resultLocation call yet. The first fetch lease is part of publication.
      require(Try(op.retireResult(scope, 0)).isFailure)
      require(!op.due(scope, 0, 10).contains(op.id))
      require(Try(op.cursor(scope, Some(1))).isFailure)
      val acks = (1 to 16).map(_ => workers.submit(new Callable[Int] {
        override def call(): Int = op.cursor(scope, Some(0))
      }))
      require(acks.forall(_.get(15, TimeUnit.SECONDS) == 1))
      require(op.resultLocation(scope, pin = true)._3 == 1)
      require(Try(op.retireResult(scope, 0)).isFailure)
      require(!op.due(scope, 0, 10).contains(op.id))
      PostgresCommitLoss(url, props, op.id, "SUCCEEDED")(_.cursor(scope, Some(1)))
      require(op.cursor(scope, Some(1)) == 2 && op.cursor(scope, Some(0)) == 2)
      require(Try(op.cursor(scope, Some(2))).isFailure)
      op.close()
      println("JOURNAL lost COMMIT reply, one publication, 16 concurrent ACKs and reader pin verified")
      println("JOURNAL lost ACK commit reply and repeated prior acknowledgements verified")

      // Keep submit/cancel races separate from the timed workload. Either
      // decision can win, but there can never be a half-published result.
      (0 until 32).foreach { index =>
        val racer = handle("racing" + index)
        try {
          val token = racer.admission("sql", 60000, 2, register).get
          val barrier = new java.util.concurrent.CyclicBarrier(2)
          val publish = workers.submit(new Callable[Boolean] {
            def call(): Boolean = {
              barrier.await(10, TimeUnit.SECONDS)
              try {
                racer.publishResult(token, scope, 1, "winner")
                true
              } catch { case _: Fenced => false }
            }
          })
          barrier.await(10, TimeUnit.SECONDS)
          racer.cancelOperation(scope)
          val won = publish.get(10, TimeUnit.SECONDS)
          require(racer.status.state == (if (won) "SUCCEEDED" else "CANCELLED"))
          require(racer.read("output/arrow") == (if (won) Some("winner") else None))
          require(Try(racer.cursor(scope, None)).isSuccess == won)
          require(racer.history.size == 1 && racer.history.head.ended > 0)
          require(Try(racer.publishResult(token, scope, 1, "stale")).failed.get.isInstanceOf[Fenced])
        } finally racer.close()
      }
      println("JOURNAL 32 publication and cancellation races verified")

      val warm = System.nanoTime()
      val durations = (0 until 1024).map(i => workers.submit(new Callable[(Long, Long, Long)] {
        def call(): (Long, Long, Long) = {
          val store = handle("warm" + i)
          try {
            val begin = System.nanoTime()
            val claim = store.admission("statement", 60000, 2, register).get
            val admitted = System.nanoTime()
            store.publishResult(claim, scope, 1, "result")
            val published = System.nanoTime()
            require(store.cursor(scope, Some(0)) == 1)
            (admitted - begin, published - admitted, System.nanoTime() - published)
          } finally store.close()
        }
      })).map(_.get(60, TimeUnit.SECONDS))
      val seconds = (System.nanoTime() - warm) / 1e9
      def reportLatency(phase: String, series: Seq[Long]): Unit = {
        val sorted = series.sorted
        val stats = Seq(500, 950, 990, 999).map { p =>
          s"p${p / 10.0}_us=${sorted((p * sorted.size - 1) / 1000) / 1000}"
        }
        println(s"JOURNAL warm phase=$phase " + stats.mkString(" "))
      }
      reportLatency("register", durations.map(_._1))
      reportLatency("publish", durations.map(_._2))
      reportLatency("ack", durations.map(_._3))
      println(s"JOURNAL warm operations=${durations.size} concurrency=16 completed_per_second=${durations.size / seconds}")
    } finally workers.shutdownNow()
  }
}
