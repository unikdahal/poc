package org.apache.spark.sql.comet.execution.shuffle

import org.apache.comet.{CometConf, CometExecIterator, CometShuffleBlockIterator}
import org.apache.comet.serde.{Compatible, OperatorOuterClass, QueryPlanSerde}
import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Final, Max, Min, Sum}
import org.apache.spark.sql.comet.{CapturedSQLConf, CometExec, CometHashAggregateExec, CometMetricNode}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{ByteType, DataType, IntegerType, LongType, ShortType}
import org.apache.spark.sql.vectorized.ColumnarBatch

/** The stock Comet reader only recognizes its own Spark shuffle dependency.
  * A protected stage already has an elected set of authenticated IPC streams.
  * Supply those as the single ShuffleScan input to Comet's regular final aggregate. */
private[sql] object RecoveryReducer {
  def plan(agg: HashAggregateExec): Option[RecoveryReducer] = {
    val conf = agg.conf
    if (!CometConf.COMET_ENABLED.get(conf) || !CometConf.COMET_EXEC_ENABLED.get(conf) ||
        !CometConf.COMET_EXEC_AGGREGATE_ENABLED.get(conf) ||
        !CometConf.COMET_SHUFFLE_DIRECT_READ_ENABLED.get(conf)) return None

    def integral(a: Attribute): Boolean = a.dataType match {
      case ByteType | ShortType | IntegerType | LongType => true
      case _ => false
    }
    // Only the common, merge-compatible buffer layout. Leave mixed phases,
    // distinct, nontrivial projections and stateful aggregates to Spark.
    if (agg.aggregateExpressions.isEmpty || agg.groupingExpressions.isEmpty ||
        !agg.child.output.forall(integral) || !agg.output.forall(integral) ||
        !agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) ||
        !agg.resultExpressions.forall {
          case _: Attribute | Alias(_: Attribute, _) => true
          case _ => false
        } || !agg.aggregateExpressions.forall { e =>
          e.mode == Final && !e.isDistinct && e.filter.isEmpty && (e.aggregateFunction match {
            case _: Count | _: Min | _: Max | _: Sum => true
            case _ => false
          })
        } ||
        CometHashAggregateExec.getSupportLevel(agg) != Compatible()) return None

    val scan = OperatorOuterClass.ShuffleScan.newBuilder().setSource("RetainedShuffle")
    agg.child.output.foreach(a => scan.addFields(QueryPlanSerde.serializeDataType(a.dataType).get))
    val input = OperatorOuterClass.Operator.newBuilder().setPlanId(agg.child.id)
      .setShuffleScan(scan).build()
    val builder = OperatorOuterClass.Operator.newBuilder().setPlanId(agg.id).addChildren(input)
    // Comet checks the actual partial below AQE before accepting COUNT. A
    // pruned or Spark-produced child must pass its stricter mixed-mode test.
    CometHashAggregateExec.convert(agg, builder, input).map { op =>
      val metrics = CometHashAggregateExec.createExec(op, agg).metrics
      new RecoveryReducer(op.toByteArray, agg.child.output.size, agg.output.map(_.dataType),
        metrics, CapturedSQLConf.capture())
    }
  }
}

private[sql] final class RecoveryReducer(plan: Array[Byte], val inputFields: Int, types: Seq[DataType],
    val metrics: Map[String, SQLMetric], sqlConf: CapturedSQLConf) extends Serializable {
  override def toString: String = "CometShuffleScan"

  def read(blocks: CometShuffleBlockIterator, ctx: TaskContext, count: Int, index: Int):
      Iterator[ColumnarBatch] =
    sqlConf.withConf {
      val node = CometMetricNode(metrics, Seq(CometMetricNode(Map.empty[String, SQLMetric])))
      node.reportSpillMetrics(ctx)
      // Comet closes its iterator at EOF or task completion. Keep a backstop
      // for errors before the native plan registers its own completion listener.
      ctx.addTaskCompletionListener[Unit](_ => blocks.close())
      new CometExecIterator(CometExec.newIterId, Array[Object](blocks), types.size,
        plan, node, count, index, shuffleBlockIterators = Map(0 -> blocks), outputTypes = types)
    }
}
