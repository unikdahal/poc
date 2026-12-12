package org.apache.spark.sql.lc

import scala.reflect.ClassTag

import org.apache.comet.rules.CometContribScanMarker
import org.apache.comet.serde.operator.CometSink
import org.apache.comet.serde.OperatorOuterClass.Operator
import org.apache.comet.shaded.arrow.memory.BufferAllocator
import org.apache.comet.shaded.arrow.vector.ipc.ArrowReader
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.comet.{CometNativeExec, CometSinkPlaceHolder}
import org.apache.spark.sql.comet.execution.arrow.CometNativeArrowSource
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.{ColumnarToRowExec, SparkPlan, UnaryExecNode}

private[lc] case class RunnerExec(
    binding: Binding, args: Seq[Attribute], keys: Seq[Attribute],
    pass: Seq[Attribute], result: Attribute, child: SparkPlan)
    extends UnaryExecNode with CometNativeArrowSource with CometContribScanMarker {
  override lazy val metrics: Map[String, SQLMetric] = Map(
    "workers" -> SQLMetrics.createMetric(sparkContext, "worker launch attempts"),
    "inputRows" -> SQLMetrics.createMetric(sparkContext, "input rows"),
    "inputBytes" -> SQLMetrics.createMetric(sparkContext, "Arrow IPC bytes sent"),
    "groups" -> SQLMetrics.createMetric(sparkContext, "summary groups"),
    "outputRows" -> SQLMetrics.createMetric(sparkContext, "output rows"),
    "outputBytes" -> SQLMetrics.createMetric(sparkContext, "validated reply buffer bytes"))

  override def scanHandler: CometSink[RunnerExec] = RunnerSink
  override def output: Seq[Attribute] = pass :+ result
  override def producedAttributes: AttributeSet = AttributeSet(result)
  override def supportsColumnar: Boolean = true
  override def requiredChildDistribution: Seq[Distribution] = Seq(
    if (keys.nonEmpty) ClusteredDistribution(keys)
    else if (binding.spec.summary) AllTuples
    else UnspecifiedDistribution)
  override def requiredChildOrdering: Seq[Seq[SortOrder]] = Seq(keys.map(SortOrder(_, Ascending)))
  override protected def doExecute(): RDD[InternalRow] = ColumnarToRowExec(this).execute()
  override protected def withNewChildInternal(next: SparkPlan): RunnerExec = copy(child = next)

  override protected def mapToReaders[T: ClassTag](
      consume: (String, org.apache.arrow.memory.BufferAllocator => org.apache.arrow.vector.ipc.ArrowReader) => Iterator[T]): RDD[T] = {
    def positions(attrs: Seq[Attribute]): Array[Int] = attrs.map { a =>
      val i = child.output.indexWhere(_.exprId == a.exprId)
      require(i >= 0, s"Missing input $a")
      i
    }.toArray
    val config = ReaderConfig(binding, child.schema, schema, positions(args), positions(keys), positions(pass))
    val taskMetrics = metrics
    child.executeColumnar().mapPartitionsInternal { batches =>
      val accept = consume.asInstanceOf[(String, BufferAllocator => ArrowReader) => Iterator[T]]
      val task = org.apache.spark.TaskContext.get()
      accept("lc_python_runner", allocator => new RunnerReader(allocator, config, batches, task, taskMetrics))
    }
  }
}

private object RunnerSink extends CometSink[RunnerExec] {
  override def createExec(nativeOp: Operator, op: RunnerExec): CometNativeExec =
    CometSinkPlaceHolder(nativeOp, op, op)
}
