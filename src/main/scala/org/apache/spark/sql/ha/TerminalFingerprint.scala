package org.apache.spark.sql.ha

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, ExprId, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Max, Min, Partial, Sum}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ShuffleExchangeExec}
import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, Metadata, ShortType}

/** Exact physical descriptor for a single file scan and partial aggregation.
  * The step's replay digest already binds the analyzed query, effective settings
  * and input inventory. Bind the physical scan, argument positions, buffer
  * layout and routing here. No Catalyst plan, row or result is cached across
  * operations. Anything outside this grammar uses the general fingerprint.
  */
private[ha] object TerminalFingerprint {
  private def column(e: Any): Boolean = e match {
    case a: AttributeReference if a.metadata == Metadata.empty => a.dataType match {
      case ByteType | ShortType | IntegerType | LongType => true
      case _ => false
    }
    case _ => false
  }

  def apply(step: String, replay: String, exchange: ShuffleExchangeExec): Option[String] = {
    if (exchange.shuffleOrigin != ENSURE_REQUIREMENTS || exchange.advisoryPartitionSize.nonEmpty)
      return None
    val hash = exchange.outputPartitioning match {
      case h: HashPartitioning if h.numPartitions == 1 && h.expressions.forall(column) => h
      case _ => return None
    }
    val agg = exchange.child match {
      case a: HashAggregateExec if !a.isStreaming && a.numShufflePartitions.isEmpty &&
          a.requiredChildDistributionExpressions.isEmpty && a.initialInputBufferOffset == 0 &&
          a.groupingExpressions.nonEmpty && a.groupingExpressions.forall(column) &&
          a.aggregateAttributes.forall(column) && a.resultExpressions.forall(column) => a
      case _ => return None
    }
    val descriptor = agg.child match {
      case s: FileSourceScanExec if s.partitionFilters.isEmpty && s.dataFilters.isEmpty &&
          s.optionalBucketSet.isEmpty && s.optionalNumCoalescedBuckets.isEmpty &&
          s.tableIdentifier.isEmpty && s.relation.bucketSpec.isEmpty &&
          s.relation.partitionSchema.isEmpty && s.output.forall(column) &&
          s.relation.fileFormat.getClass == classOf[ParquetFileFormat] =>
        (Replay.parquet(s.relation), s.requiredSchema.json, s.disableBucketedScan)
      case s: BatchScanExec if s.output.forall(column) =>
        val table = RetainedFanout.pinned(s).getOrElse(return None)
        ("iceberg/" + Replay.iceberg(table), s.scan.readSchema().json, false)
      case _ => return None
    }
    val functions = agg.aggregateExpressions
    if (functions.isEmpty || !functions.forall { e =>
      e.mode == Partial && !e.isDistinct && e.filter.isEmpty && (e.aggregateFunction match {
        case c: Count => c.children.nonEmpty && c.children.forall {
          case Literal(1, IntegerType) => true
          case x => column(x)
        }
        case f @ (_: Sum | _: Min | _: Max) => f.children.forall(column)
        case _ => false
      })
    }) return None

    // Assign IDs in source order before walking references. A switch between
    // two same-typed inputs must change the digest even if the schema doesn't.
    val slots = mutable.Map.empty[ExprId, Int]
    def slot(id: ExprId): Int = slots.getOrElseUpdate(id, slots.size)
    def field(a: Attribute) = (slot(a.exprId), a.name, a.dataType.typeName, a.nullable)
    val input = agg.child.output.map(field)
    val grouping = agg.groupingExpressions.map(a => field(a.toAttribute))
    val operations = functions.map { e =>
      val f = e.aggregateFunction
      val mode = f match { case s: Sum => s.evalMode.toString; case _ => "" }
      val args = f.children.map {
        case a: AttributeReference => Some(field(a))
        case _ => None // the only admitted literal is integer 1 in COUNT
      }
      (f.getClass.getName, mode, slot(e.resultId), args,
        f.aggBufferAttributes.map(field), f.inputAggBufferAttributes.map(field))
    }
    val source = (descriptor._1, descriptor._2, descriptor._3, input)
    val buffers = (agg.aggregateAttributes.map(field), agg.output.map(field))
    val routes = hash.expressions.map(e => field(e.asInstanceOf[AttributeReference]))
    Some(Codec.digest(("terminal-hash-1-v1", step, replay, source, grouping, operations, buffers, routes)))
  }
}
