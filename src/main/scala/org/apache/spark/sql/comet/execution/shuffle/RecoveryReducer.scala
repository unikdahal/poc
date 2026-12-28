package org.apache.spark.sql.comet.execution.shuffle

import org.apache.comet.{CometConf, CometExecIterator, CometShuffleBlockIterator}
import org.apache.comet.serde.{Compatible, OperatorOuterClass, QueryPlanSerde}
import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Final, Max, Min, Partial, Sum}
import org.apache.spark.sql.comet.{CapturedSQLConf, CometExec, CometHashAggregateExec, CometMetricNode, CometNativeExec}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{ByteType, DataType, IntegerType, LongType, ShortType}
import org.apache.spark.sql.vectorized.ColumnarBatch

/** The stock Comet reader only recognizes its own Spark shuffle dependency.
  * A protected stage already has an elected set of authenticated IPC streams.
  * Supply those as the single ShuffleScan input to Comet's regular final aggregate. */
private[sql] object RecoveryReducer {
  private def scanFor(agg: HashAggregateExec): Option[OperatorOuterClass.Operator] = {
    val fields = agg.child.output.map(a => QueryPlanSerde.serializeDataType(a.dataType))
    if (fields.exists(_.isEmpty)) return None
    val scan = OperatorOuterClass.ShuffleScan.newBuilder().setSource("RetainedShuffle")
    fields.foreach(field => scan.addFields(field.get))
    Some(OperatorOuterClass.Operator.newBuilder().setPlanId(agg.child.id).setShuffleScan(scan).build())
  }

  /** Comet checks the partial that supplied the intermediate buffers when
    * serializing a native final COUNT. Re-derive just that operator from the
    * matched exchange, with a schema-only input. No producer runs on a hit. */
  def describe(agg: HashAggregateExec): Option[RecoveryPartial] = {
    if (agg.aggregateExpressions.isEmpty || !agg.aggregateExpressions.forall(_.mode == Partial) ||
        CometHashAggregateExec.getSupportLevel(agg) != Compatible()) return None
    // Comet requires the child operator both in the builder and in the
    // converter arguments. Only this metadata copy sees the raw input schema.
    val input = scanFor(agg).getOrElse(return None)
    val builder = OperatorOuterClass.Operator.newBuilder().setPlanId(agg.id).addChildren(input)
    CometHashAggregateExec.convert(agg, builder, input).map { op =>
      new RecoveryPartial(CometHashAggregateExec.createExec(op, agg))
    }
  }

  def plan(agg: HashAggregateExec, partial: Option[RecoveryPartial]): Option[RecoveryReducer] = {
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

    val input = scanFor(agg).getOrElse(return None)
    val builder = OperatorOuterClass.Operator.newBuilder().setPlanId(agg.id).addChildren(input)
    // The only native plan input is the ShuffleScan above. The descriptor
    // is visible to the serializer's buffer checks, never to Spark execution.
    val binding = partial.fold(agg) { state =>
      require(state.producer.output == agg.child.output, "Retained aggregate buffer mismatch")
      agg.copy(child = state.producer)
    }
    CometHashAggregateExec.convert(binding, builder, input).map { op =>
      val metrics = CometHashAggregateExec.createExec(op, agg).metrics
      new RecoveryReducer(op.toByteArray, agg.child.output.size, agg.output.map(_.dataType),
        metrics, CapturedSQLConf.capture())
    }
  }
}

private[sql] final class RecoveryPartial private[shuffle] (
    @transient private[shuffle] val producer: CometNativeExec) extends Serializable {
  override def toString: String = "RetainedPartial"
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
