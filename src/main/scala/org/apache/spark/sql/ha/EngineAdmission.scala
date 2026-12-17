package org.apache.spark.sql.ha

import java.util.concurrent.{RejectedExecutionException, ScheduledThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.LongAdder
import scala.collection.mutable
import org.apache.spark.SparkContext
import org.apache.spark.util.ThreadUtils

/** One shared queue per SparkContext. Bypass a head tenant which has reached
  * its quota. Capacity and queue slots are released even on interruption. */
private[ha] final class EngineAdmission(capacity: Int, perTenant: Int, queueSize: Int, timeout: Long) {
  require(capacity >= 1 && capacity <= 32 && perTenant >= 1 && perTenant <= capacity)
  require(queueSize >= 0 && queueSize <= 1024 && timeout >= 0 && timeout <= 60000)
  private final class Waiter(val tenant: String)
  private val queue = mutable.ListBuffer.empty[Waiter]
  private val active = mutable.Map.empty[String, Int].withDefaultValue(0)
  private var running = 0
  val rejects = new LongAdder
  val admitted = new LongAdder
  val waitNanos = new LongAdder
  private def reject(): Nothing = {
    rejects.increment()
    throw new RejectedExecutionException("Engine or tenant concurrency limit")
  }

  private def acquire(tenant: String): Unit = synchronized {
    val start = System.nanoTime()
    val deadline = start + TimeUnit.MILLISECONDS.toNanos(timeout)
    val waiter = new Waiter(tenant)
    queue += waiter
    try {
      while (running >= capacity ||
          !queue.find(w => active(w.tenant) < perTenant).contains(waiter)) {
        val remaining = deadline - System.nanoTime()
        if (queue.size > queueSize || remaining <= 0 ||
            queue.count(_.tenant == tenant) > math.max(1, queueSize / 2)) reject()
        TimeUnit.NANOSECONDS.timedWait(this, remaining)
      }
      running += 1
      active(tenant) += 1
      admitted.increment()
      waitNanos.add(System.nanoTime() - start)
    } finally {
      queue -= waiter
      notifyAll()
    }
  }
  def run[A](tenant: String)(body: => A): A = {
    acquire(tenant)
    try body finally synchronized {
      running -= 1
      active(tenant) -= 1
      if (active(tenant) == 0) active.remove(tenant)
      notifyAll()
    }
  }
  def metrics: String = synchronized {
    s"""spark_ha_active_queries $running
       |spark_ha_queued_queries ${queue.size}
       |spark_ha_active_tenants ${active.size}
       |spark_ha_admissions_total ${admitted.sum()}
       |spark_ha_rejections_total ${rejects.sum()}
       |spark_ha_admission_wait_seconds_total ${waitNanos.sum() / 1e9}
       |""".stripMargin
  }
}
private[ha] object EngineAdmission {
  private val engines = new java.util.WeakHashMap[SparkContext, EngineAdmission]()
  def apply(sc: SparkContext): EngineAdmission = synchronized {
    engines.computeIfAbsent(sc, _ => {
      val conf = sc.getConf
      val max = conf.getInt("spark.ha.maxQueries", 16)
      new EngineAdmission(max, conf.getInt("spark.ha.maxTenantQueries", math.min(max, 4)),
        conf.getInt("spark.ha.maxQueued", 64), conf.getLong("spark.ha.admissionTimeoutMs", 2000L))
    })
  }
  val renewals = new ScheduledThreadPoolExecutor(32, ThreadUtils.namedThreadFactory("ha-lease"))
  renewals.setRemoveOnCancelPolicy(true)
}
