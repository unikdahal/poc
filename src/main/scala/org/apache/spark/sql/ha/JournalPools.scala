package org.apache.spark.sql.ha

import java.sql.{Connection, SQLTransientConnectionException}
import java.util.Properties
import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.JavaConverters._
import scala.collection.mutable

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}

/** A bounded registry per engine classloader. Identity includes every JDBC property,
  * including a rotated password, currentSchema and TLS configuration. Do not log keys.
  * A reference covers a whole transaction, including checkout and connection return.
  */
private[ha] object JournalPools {
  val MaxConnections = 5
  private val MaxPools = 8
  private val idleNanos = TimeUnit.MINUTES.toNanos(2)
  private type Key = (String, Map[String, String])
  private val pools = mutable.Map.empty[Key, Entry]

  // Use local settings for caller-owned pools. Hikari initializes these once per socket.
  // Never downgrade an operator's stronger remote_apply policy.
  private def settings(local: Boolean): String = {
    val scope = if (local) "local " else ""
    s"""set ${scope}lock_timeout='1500ms';
       |set ${scope}statement_timeout='5s';
       |set ${scope}idle_in_transaction_session_timeout='8s';
       |select set_config('synchronous_commit',
       |  case when current_setting('synchronous_commit')='remote_apply'
       |  then 'remote_apply' else 'on' end, $local)""".stripMargin
  }

  def configureExternal(db: Connection): Unit =
    RunStore.use(db.createStatement())(_.execute(settings(local = true)))

  private final class Entry(key: Key) {
    private val c = new HikariConfig()
    c.setJdbcUrl(key._1)
    key._2.foreach { case (name, value) => c.addDataSourceProperty(name, value) }
    c.setMaximumPoolSize(MaxConnections)
    c.setMinimumIdle(0)
    c.setConnectionTimeout(2000)
    c.setValidationTimeout(1000)
    c.setIdleTimeout(60000)
    c.setInitializationFailTimeout(-1) // No network I/O inside the registry monitor.
    c.setConnectionInitSql(settings(local = false))
    c.addDataSourceProperty("connectTimeout", "2")
    c.addDataSourceProperty("loginTimeout", "3")
    c.addDataSourceProperty("socketTimeout", "8")
    c.addDataSourceProperty("tcpKeepAlive", "true")
    c.addDataSourceProperty("targetServerType", "primary")
    c.addDataSourceProperty("ApplicationName", "batch-ha")
    val source = new HikariDataSource(c)
    val checked = new AtomicBoolean(false)
    var references = 0
    var lastUsed = System.nanoTime()
  }

  def prometheus: String = synchronized {
    val beans = pools.valuesIterator.flatMap(e => Option(e.source.getHikariPoolMXBean)).toVector
    s"""spark_ha_jdbc_pools ${beans.size}
       |spark_ha_jdbc_connections ${beans.map(_.getTotalConnections).sum}
       |spark_ha_jdbc_active ${beans.map(_.getActiveConnections).sum}
       |spark_ha_jdbc_waiters ${beans.map(_.getThreadsAwaitingConnection).sum}
       |""".stripMargin
  }

  private def reap(): Unit = {
    val expired = synchronized {
      val cutoff = System.nanoTime() - idleNanos
      val idle = pools.iterator.collect {
        case (key, e) if e.references == 0 && e.lastUsed < cutoff => key
      }.toVector
      idle.flatMap(pools.remove)
    }
    expired.foreach(_.source.close())
  }

  private val reaper = Executors.newSingleThreadScheduledExecutor(new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val thread = new Thread(r, "ha-journal-idle")
      thread.setDaemon(true)
      thread
    }
  })
  reaper.scheduleWithFixedDelay(new Runnable {
    override def run(): Unit = reap()
  }, 30, 30, TimeUnit.SECONDS)

  final class Client(url: String, properties: Properties) {
    private val key: Key = (url, properties.stringPropertyNames().asScala.iterator
      .map(name => name -> properties.getProperty(name)).toMap)

    def withConnection[A](body: Connection => A): A = {
      val entry = JournalPools.synchronized {
        val e = pools.getOrElseUpdate(key, {
          if (pools.size >= MaxPools)
            throw new SQLTransientConnectionException("Journal pool identity limit reached", "53300")
          new Entry(key)
        })
        e.references += 1
        e
      }
      try RunStore.use(entry.source.getConnection) { db =>
        if (!entry.checked.get()) {
          JournalMigrations.verify(db)
          entry.checked.set(true)
        }
        body(db)
      } finally JournalPools.synchronized {
        entry.references -= 1
        entry.lastUsed = System.nanoTime()
      }
    }
  }
}
