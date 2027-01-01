package org.apache.spark.sql.ha

import java.util.concurrent.atomic.LongAdder

/** Process counters for a single engine classloader. Never label by SQL text,
  * operation, user, exception message, object path or database configuration. */
private[ha] object RecoveryMetrics {
  // Process totals. Nested measurements overlap and must not be added.
  private val timings = Vector("planning", "startup", "manager", "register", "producer", "commit",
    "seal", "collect", "teardown", "physical", "publish", "fingerprint", "terminal_fingerprint",
    "manifest", "admission", "materialize", "manager_init", "initial_ack", "route_wait", "reader_open").map(_ -> new LongAdder).toMap
  def timed[A](phase: String)(body: => A): A = {
    val clock = timings(phase)
    val start = System.nanoTime()
    try body finally clock.add(System.nanoTime() - start)
  }
  def nanos: Map[String, Long] = timings.map { case (phase, clock) => phase -> clock.sum() } +
    ("journal" -> journalNanos.sum())

  val journalCalls = new LongAdder
  val journalNanos = new LongAdder
  val jdbcFailures = new LongAdder
  val fenced = new LongAdder
  val earlyRegistrations = new LongAdder
  val electedMaps = new LongAdder
  val taskRoutes = new LongAdder
  val retainedLogicalBytes = new LongAdder
  val retainedReadFailures = new LongAdder
  val restoredMaps = new LongAdder
  val producedMaps = new LongAdder
  val resultBytes = new LongAdder
  val deliveredBytes = new LongAdder
  val fetchNanos = new LongAdder
  val fetches = new LongAdder
  val cleanups = new LongAdder
  val cleanupFailures = new LongAdder

  def observeTransaction[A](body: => A): A = {
    val start = System.nanoTime()
    try body catch {
      case e: Fenced =>
        fenced.increment()
        throw e
      case e: java.sql.SQLException =>
        jdbcFailures.increment()
        throw e
    } finally {
      journalNanos.add(System.nanoTime() - start)
      journalCalls.increment()
    }
  }

  def prometheus: String =
    timings.iterator.map { case (phase, clock) =>
      s"spark_ha_${phase}_seconds_total ${clock.sum() / 1e9}\n"
    }.mkString + s"""spark_ha_journal_calls_total ${journalCalls.sum()}
       |spark_ha_journal_seconds_total ${journalNanos.sum() / 1e9}
       |spark_ha_jdbc_failures_total ${jdbcFailures.sum()}
       |spark_ha_fenced_total ${fenced.sum()}
       |spark_ha_task_routes_total ${taskRoutes.sum()}
       |spark_ha_scheduler_elected_maps_total ${electedMaps.sum()}
       |spark_ha_early_registrations_total ${earlyRegistrations.sum()}
       |spark_ha_retained_logical_bytes_total ${retainedLogicalBytes.sum()}
       |spark_ha_retained_read_failures_total ${retainedReadFailures.sum()}
       |spark_ha_engine_reused_maps_total ${restoredMaps.sum()}
       |spark_ha_engine_produced_maps_total ${producedMaps.sum()}
       |spark_ha_published_result_bytes_total ${resultBytes.sum()}
       |spark_ha_result_read_bytes_total ${deliveredBytes.sum()}
       |spark_ha_result_read_seconds_total ${fetchNanos.sum() / 1e9}
       |spark_ha_result_reads_total ${fetches.sum()}
       |spark_ha_result_cleanups_total ${cleanups.sum()}
       |spark_ha_result_cleanup_failures_total ${cleanupFailures.sum()}
       |""".stripMargin
}
