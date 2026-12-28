package org.apache.spark.sql.ha

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Final, Max, Min, Partial, Sum}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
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
                if partial.aggregateExpressions.forall(_.mode == Partial) &&
                  partial.child.isInstanceOf[FileSourceScanExec] =>
              val scan = partial.child.asInstanceOf[FileSourceScanExec]
              val n = partitions(h.numPartitions, scan.relation.location.sizeInBytes,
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
