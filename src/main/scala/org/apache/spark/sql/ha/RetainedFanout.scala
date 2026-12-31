package org.apache.spark.sql.ha

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Final, Max, Min, Partial, Sum}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.iceberg.{BaseTable, SnapshotSummary}
import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ShuffleExchangeExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, ShortType}

/** Coalesce at the writer for small, fixed-width, terminal merges. AQE can
  * combine reads after materialization, but by then the IPC blocks, file
  * reservations and per-reducer proofs have already been paid for. */
private[ha] object RetainedFanout {
  private val Enabled = "spark.sql.ha.retained.adaptiveFanout.enabled"

  // A compressed file length is an estimate, not a bound. Allow 8x expansion
  // and leave larger scans to ordinary AQE. Never derive a retry's routing
  // from available executors, scheduling order or a sample.
  def partitions(current: Int, bytes: Long, advisory: Long, minimum: Int): Int = {
    val target = advisory / 8
    if (bytes <= 0 || target <= 0 || bytes > advisory || current <= minimum) current
    else math.min(current.toLong, math.max(minimum.toLong, 1L + (bytes - 1) / target)).toInt
  }

  // Do not estimate from the current snapshot or from the number of available
  // executors. The summary is already loaded by IcebergSnapshots.bind/current.
  // Avoid planning scan tasks twice or listing objects for a size estimate.
  private[ha] def summaryBytes(summary: java.util.Map[String, String]): Option[Long] = {
    def number(key: String) = Option(summary.get(key)).flatMap(v =>
      scala.util.Try(v.toLong).toOption.filter(_ >= 0L))
    for {
      bytes <- number(SnapshotSummary.TOTAL_FILE_SIZE_PROP) if bytes > 0L
      rows <- number(SnapshotSummary.TOTAL_RECORDS_PROP) if rows > 0L
      deletes <- number(SnapshotSummary.TOTAL_DELETE_FILES_PROP) if deletes == 0L
    } yield bytes
  }

  private[ha] def pinned(scan: BatchScanExec): Option[SparkTable] = scan.table match {
    case t: SparkTable if scan.runtimeFilters.isEmpty && t.snapshotId() != null &&
        t.branch() == null && t.table().isInstanceOf[BaseTable] => Some(t)
    case _ => None
  }

  private def inputBytes(plan: SparkPlan): Option[Long] = plan match {
    case file: FileSourceScanExec => Some(file.relation.location.sizeInBytes)
    case scan: BatchScanExec => pinned(scan).flatMap { t =>
      Option(t.table().snapshot(t.snapshotId().longValue())).flatMap(s =>
        Option(s.summary()).flatMap(summaryBytes))
    }
    case _ => None
  }

  private def integral(a: Attribute): Boolean = a.dataType match {
    case LongType | IntegerType | ShortType | ByteType => true
    case _ => false
  }

  def apply(plan: SparkPlan, conf: SQLConf): SparkPlan = plan match {
    case agg: HashAggregateExec if conf.getConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED) &&
        conf.getConf(SQLConf.COALESCE_PARTITIONS_ENABLED) &&
        conf.getConf(SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM).isEmpty &&
        conf.getConfString(Enabled, "true").toBoolean &&
        agg.groupingExpressions.nonEmpty && agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
        agg.aggregateExpressions.nonEmpty && agg.aggregateExpressions.forall { e =>
          e.mode == Final && !e.isDistinct && e.filter.isEmpty && (e.aggregateFunction match {
            case _: Sum | _: Count | _: Min | _: Max => true
            case _ => false
          })
        } =>
      agg.child match {
        case e: ShuffleExchangeExec if e.shuffleOrigin == ENSURE_REQUIREMENTS &&
            e.output.forall(integral) && e.advisoryPartitionSize.isEmpty =>
          (e.outputPartitioning, e.child) match {
            case (h: HashPartitioning, partial: HashAggregateExec)
                if partial.aggregateExpressions.forall(_.mode == Partial) =>
              val bytes = inputBytes(partial.child).getOrElse(return plan)
              val n = partitions(h.numPartitions, bytes,
                conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES),
                conf.getConf(SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM).getOrElse(1))
              if (n == h.numPartitions) plan else {
                val exchange = e.copy(outputPartitioning = h.copy(numPartitions = n))
                exchange.copyTagsFrom(e)
                agg.withNewChildren(Seq(exchange))
              }
            case _ => plan
          }
        case _ => plan
      }
    case _ => plan
  }
}
