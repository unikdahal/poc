package org.apache.spark.sql.ha

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.sql.{Connection, DriverManager, SQLException}
import java.util.Properties

/** Deployment entry point. Never requires Spark, a job file, a frame key or a run ID. */
object JournalMigrations {
  // Append only. Shipped scripts double as checksums for the runtime compatibility check.
  private val scripts = Vector("V001__journal.sql", "V002__artifact_prefix.sql", "V003__operations.sql")
  private lazy val migrations = scripts.zipWithIndex.map { case (name, index) =>
    val stream = Option(getClass.getResourceAsStream("migrations/" + name)).getOrElse(
      throw new IllegalStateException(s"Missing journal migration $name"))
    val sql = RunStore.use(stream)(s => new String(s.readAllBytes(), UTF_8))
    (index + 1, sql, Digest(sql))
  }

  private[ha] def fixture(db: Connection): Unit = synchronized {
    require(db.getMetaData.getDatabaseProductName == "H2", "Automatic setup is only for H2")
    RunStore.use(db.createStatement()) { stmt =>
      stmt.execute(migrations.head._2)
      stmt.execute(migrations(2)._2)
    }
  }

  private def history(db: Connection): Vector[(Int, String)] = RunStore.use(db.createStatement()) { s =>
    val rs = s.executeQuery("select version,checksum from ha_schema_versions order by version")
    val rows = Vector.newBuilder[(Int, String)]
    while (rs.next()) rows += ((rs.getInt(1), rs.getString(2)))
    rows.result()
  }

  private def checkedVersion(db: Connection): Int = {
    val found = history(db)
    require(found == migrations.take(found.size).map(m => (m._1, m._3)),
      "Unknown or modified journal migration. Check the database and release versions")
    found.size
  }

  private[ha] def verify(db: Connection): Unit = {
    try require(checkedVersion(db) == migrations.size, "Upgrade the journal with bin/ha migrate")
    catch {
      case e: SQLException if e.getSQLState == "42P01" =>
        throw new SQLException("Missing journal schema. Run bin/ha migrate before deployment", "42P01", e)
    }
  }

  // IF NOT EXISTS alone can race on pg_type during the very first deployment.
  // Save only the bootstrap, then serialize migrators on this schema's version table.
  private def bootstrap(db: Connection): Unit = RunStore.use(db.createStatement()) { s =>
    val start = db.setSavepoint()
    try s.execute("""create table if not exists ha_schema_versions (
      version integer primary key, checksum varchar(64) not null,
      installed_at timestamptz not null default clock_timestamp())""")
    catch {
      case e: SQLException if Set("23505", "42P07")(e.getSQLState) => db.rollback(start)
    }
    db.releaseSavepoint(start)
    s.execute("lock table ha_schema_versions in exclusive mode")
  }

  private[ha] def migrate(url: String, credentials: Properties): Unit = {
    require(url.startsWith("jdbc:postgresql:"), "bin/ha migrate requires a PostgreSQL writer")
    RunStore.use(DriverManager.getConnection(url, credentials)) { db =>
      db.setAutoCommit(false)
      try {
        RunStore.use(db.createStatement()) { s =>
          s.execute("set local lock_timeout = '10s'")
          s.execute("set local statement_timeout = '5min'")
        }
        bootstrap(db)
        val current = checkedVersion(db)
        migrations.drop(current).foreach { case (version, sql, checksum) =>
          RunStore.use(db.createStatement())(_.execute(sql))
          RunStore.use(db.prepareStatement(
            "insert into ha_schema_versions(version,checksum) values (?,?)")) { p =>
            p.setInt(1, version)
            p.setString(2, checksum)
            p.executeUpdate()
          }
        }
        // Adopting a pre-migration journal must preserve the old columns and primary keys.
        RunStore.use(db.createStatement()) { s =>
          s.executeQuery("""select r.run_id,r.request_hash,r.state,r.term,r.owner,r.deadline,
            r.application,r.next_shuffle,a.run_id,a.item,a.payload,a.digest,t.run_id,t.term,
            t.started,t.heartbeat,t.progress,t.ended,t.app,t.reason,t.produced,t.reused,
            t.stored_bytes,q.run_id,q.item,q.digest,o.run_id,o.domain_hash,o.ciphertext,
            o.page_count,o.next_page,o.reader_until,o.expired
            from ha_runs r, ha_artifacts a, ha_attempts t, ha_quarantine q, ha_operations o where false""")
          val rs = s.executeQuery("""select c.relname, pg_get_constraintdef(k.oid)
            from pg_class c join pg_constraint k on c.oid=k.conrelid
            where c.relnamespace=current_schema()::regnamespace and k.contype='p'
            and c.relname in ('ha_runs','ha_attempts','ha_artifacts','ha_quarantine','ha_operations')""")
          val keys = Map.newBuilder[String, String]
          while (rs.next()) keys += rs.getString(1) -> rs.getString(2)
          require(keys.result() == Map("ha_runs" -> "PRIMARY KEY (run_id)",
            "ha_attempts" -> "PRIMARY KEY (run_id, term)",
            "ha_artifacts" -> "PRIMARY KEY (run_id, item)",
            "ha_operations" -> "PRIMARY KEY (run_id)",
            "ha_quarantine" -> "PRIMARY KEY (run_id)"), "Incompatible journal primary keys")
        }
        db.commit()
      } catch {
        case e: Throwable => RunStore.preserve(e)(db.rollback()); throw e
      }
    }
  }

  private[ha] def settings: (String, Properties) = {
    def required(key: String): String = sys.env.get(key).filter(_.nonEmpty).getOrElse(
      throw new IllegalArgumentException(s"Missing $key"))
    val credentials = new Properties()
    credentials.setProperty("user", required("HA_DB_USER"))
    credentials.setProperty("password", Files.readString(Paths.get(required("HA_DB_PASSWORD_FILE"))).stripLineEnd)
    credentials.setProperty("connectTimeout", "3")
    credentials.setProperty("loginTimeout", "5")
    credentials.setProperty("targetServerType", "primary")
    credentials.setProperty("ApplicationName", "batch-ha-migrate")
    (required("HA_JDBC_URL"), credentials)
  }

  def main(args: Array[String]): Unit = {
    require(args.isEmpty, "Usage: bin/ha migrate")
    val (url, credentials) = settings
    migrate(url, credentials)
    println(s"HA JOURNAL version=${migrations.size}")
  }
}
