package org.apache.spark.sql.comet.execution.shuffle

import org.apache.comet.serde.{OperatorOuterClass, QueryPlanSerde}
import org.apache.comet.shuffle.CelebornMapOutputPusher
import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition}
import org.apache.spark.sql.comet.{CapturedSQLConf, CometHashAggregateExec, CometIcebergNativeScanExec, CometMetricNode, CometNativeExec, CometNativeScanExec}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, TimestampNTZType, TimestampType}
import org.apache.spark.sql.vectorized.ColumnarBatch

/** All access to fork-private native planning APIs lives here. No Spark shuffle
  * dependency is registered. Recovery owns the physical IDs and commit fence. */
private[sql] object RecoveryBridge {
  def eligible(child: SparkPlan, layout: Partitioning): Boolean =
    child.isInstanceOf[CometNativeExec] &&
      child.output.forall(a => QueryPlanSerde.serializeDataType(a.dataType).isDefined) &&
      (layout match {
        case SinglePartition => true
        case h: HashPartitioning => h.expressions.forall {
          case a: Attribute => a.dataType match {
            case ByteType | ShortType | IntegerType | LongType | BooleanType | FloatType |
                DoubleType | DateType | TimestampType | TimestampNTZType | BinaryType |
                StringType | _: DecimalType => true
            case _ => false
          }
          case _ => false
        }
        case _ => false
      })

  /** Use the very same partition descriptors as buildNativeContext. Never
    * force subqueries or DPP when preparing a worker reservation. */
  def fixedInputMaps(child: SparkPlan): Option[Int] = child match {
    case a: CometHashAggregateExec => a.child match {
      case s: CometNativeScanExec if s.scan != null && s.dataFilters.isEmpty &&
          s.partitionFilters.isEmpty && s.scan.dataFilters.isEmpty && s.scan.partitionFilters.isEmpty &&
          s.originalPlan.dataFilters.isEmpty && s.originalPlan.partitionFilters.isEmpty &&
          s.relation.bucketSpec.isEmpty && s.relation.partitionSchema.isEmpty =>
        Some(s.perPartitionData.length)
      case s: CometIcebergNativeScanExec if s.originalPlan != null &&
          s.runtimeFilters.isEmpty && s.originalPlan.runtimeFilters.isEmpty =>
        // The real native writer uses this same lazy array. Never touch it
        // before runtime filters have run, or for an already pruned producer.
        Some(s.perPartitionData.length)
      case _ => None
    }
    case _ => None
  }

  def schema(output: Seq[Attribute]): Array[Byte] = {
    val scan = OperatorOuterClass.ShuffleScan.newBuilder()
    output.foreach(a => scan.addFields(QueryPlanSerde.serializeDataType(a.dataType).get))
    scan.build().toByteArray
  }

  def split(partition: Partition): Option[(Int, Array[Byte])] = partition match {
    case p: CometNativeShuffleInputPartition if p.inputPartitions.isEmpty &&
        p.planDataByKey.size == 1 => Some((p.index, p.planDataByKey.values.head))
    case _ => None
  }

  def prepare(child: SparkPlan, layout: Partitioning):
      (RDD[Product2[Int, ColumnarBatch]], RecoveryWriter) = {
    val native = child.asInstanceOf[CometNativeExec]
    val sc = native.session.sparkContext
    val ctx = native.buildNativeContext()
    val node = CometMetricNode.fromCometPlan(child)
    val metrics = CometMetricNode.shuffleMetrics(sc) +
      ("dataSize" -> SQLMetrics.createSizeMetric(sc, "native shuffle bytes"))
    val input = new CometNativeShuffleInputRDD(sc, ctx.inputs, ctx.numPartitions,
      ctx.shuffleScanIndices, CometMetricNode(metrics, Seq(node)), ctx.perPartitionByKey)
    val spec = NativeShuffleSpec(native.nativeOp, node, ctx.copy(perPartitionByKey = Map.empty),
      CapturedSQLConf.capture())
    (input, new RecoveryWriter(spec, layout, child.output, metrics, ctx.numPartitions))
  }
}

private[sql] final class RecoveryWriter(spec: NativeShuffleSpec, layout: Partitioning,
    attrs: Seq[Attribute], metrics: Map[String, SQLMetric], parts: Int) extends Serializable {
  def write(ctx: TaskContext, inputs: Iterator[Product2[Int, ColumnarBatch]],
      shuffle: Int, destination: CelebornMapOutputPusher): Unit = {
    val writer = new CometNativeShuffleWriter[Int, ColumnarBatch](spec, layout, attrs,
      metrics, parts, shuffle, ctx.taskAttemptId(), ctx, ctx.taskMetrics().shuffleWriteMetrics,
      remoteDestination = Some(CelebornNativeShuffleDestination(destination,
        destination.maxFrameBytes(), layout.numPartitions, commitAuthorized = true,
        commitValidator = () => !ctx.isInterrupted())))
    var success = false
    try {
      writer.write(inputs)
      success = true
    } finally writer.stop(success)
  }
}
