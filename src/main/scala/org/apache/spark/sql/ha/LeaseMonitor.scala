package org.apache.spark.sql.ha

import java.sql.{SQLException, SQLRecoverableException, SQLTransientException}
import java.util.concurrent.{Callable, ExecutionException, TimeUnit, TimeoutException}
import org.apache.spark.util.ThreadUtils

/** A successful transaction establishes a conservative lower bound on the next
  * deadline. Start the clock BEFORE sending the request. An ambiguous commit,
  * pulse or failed renewal never moves this bound. Bound even a stuck JDBC call. */
private[ha] final class LeaseMonitor(leaseMs: Long, initial: Long) {
  private val budget = TimeUnit.MILLISECONDS.toNanos(leaseMs - math.max(1L, math.min(5000L, leaseMs / 5)))
  private var confirmed = initial
  private def remaining = budget - (System.nanoTime() - confirmed)

  def renew[A](action: => A): A = {
    var delay = 100L
    var failure: SQLException = null
    def expired(): Nothing = throw new TimeoutException("Lease renewal safety deadline reached")
      .initCause(failure)
    while (remaining > 0) {
      val start = System.nanoTime()
      val request = LeaseMonitor.pool.submit(new Callable[A] {
        override def call(): A = action
      })
      try {
        val result = request.get(remaining, TimeUnit.NANOSECONDS)
        if (remaining <= 0) expired()
        confirmed = start
        return result
      } catch {
        case ex: ExecutionException => ex.getCause match {
          case sql: SQLException if LeaseMonitor.transient(sql) =>
            LeaseMonitor.retries.increment()
            failure = sql
            System.err.println(s"HA MONITOR_RETRY sqlState=${sql.getSQLState} delayMs=$delay")
            TimeUnit.NANOSECONDS.sleep(math.min(remaining, TimeUnit.MILLISECONDS.toNanos(delay)))
            delay = math.min(1000L, delay * 2)
          case other => throw other
        }
        case _: TimeoutException => expired()
      } finally if (!request.isDone) request.cancel(true)
    }
    expired()
  }
}

private[ha] object LeaseMonitor {
  private val retries = new java.util.concurrent.atomic.LongAdder()
  def metrics: String = s"spark_ha_lease_retry_total ${retries.sum()}\n"
  private val pool = ThreadUtils.newDaemonCachedThreadPool("ha-renew", 32)
  def transient(e: SQLException): Boolean = {
    val state = Option(e.getSQLState).getOrElse("")
    e.isInstanceOf[SQLTransientException] || e.isInstanceOf[SQLRecoverableException] ||
      state.startsWith("08") || state.startsWith("40") ||
      Set("55P03", "57014", "57P01", "57P02", "57P03", "25006", "53300")(state)
  }
}
