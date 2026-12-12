package org.apache.spark.sql.ha

import scala.collection.concurrent.TrieMap
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration

import org.apache.spark.{MapOutputStatistics, Partition, SparkContext, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, ExprId}
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.comet.CometExecPartition
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.datasources.FilePartition
import org.apache.spark.sql.execution.exchange.{ShuffleExchangeExec, ShuffleExchangeLike, ShuffleOrigin}
import org.apache.spark.util.ThreadUtils

private[ha] case class Layout(maps: Int, width: Int, reducers: Int, splits: String) {
  require(maps >= 0 && width > 0 && reducers > 0)
  def starts: Range = 0 until maps by width
  def count(first: Int): Int = math.min(width, maps - first)
}

private[ha] case class SavedRange(key: String, seal: Seal, digest: String)

/** One instance per SQL step in the supervised driver. Only immutable read metadata goes to tasks. */
private[ha] final class Recovery(val step: String, shuffle: DriverShuffle, store: RunStore,
    owner: Owner, rangeMaps: Int, strict: Boolean, base: String, packBytes: Long) {
  def endpoint: Endpoint = shuffle.reader()
  private val jobs = new java.util.concurrent.ConcurrentHashMap[String, Future[Vector[Seal]]]()
  private val used = TrieMap.empty[Int, SavedRange]

  def pinRoots(plan: SparkPlan, required: Boolean): Unit = {
    // Compare only the outermost protected exchanges. A complete exchange correctly
    // hides any number of upstream exchanges on the next attempt.
    def roots(p: SparkPlan): Seq[String] = p match {
      case a: AdaptiveSparkPlanExec => roots(a.initialPlan)
      case e: ProtectedExchange => Seq(e.key)
      case _ => p.children.flatMap(roots)
    }
    val initial = plan match {
      case a: AdaptiveSparkPlanExec => a.initialPlan
      case _ => plan
    }
    def covered(p: SparkPlan): Boolean = p match {
      case _: ProtectedExchange => true
      case _ => p.children.nonEmpty && p.children.forall(covered)
    }
    if (required) require(covered(initial),
      s"Step $step has input paths without a protected exchange")
    val names = initial.collect { case p => p.getClass.getSimpleName.stripSuffix("Exec") }
    println(s"HA OPERATORS step=$step names=${names.distinct.mkString(",")}")
    val keys = roots(plan)
    println(s"HA COVERAGE step=$step roots=${keys.size}")
    if (strict) store.record(owner, s"roots/$step", Codec.encode(keys))
  }

  private def ranges(key: String, layout: Layout): Vector[SavedRange] =
    layout.starts.flatMap { first =>
      val item = s"seal/$key/$first"
      store.read(item).map { data =>
        val seal = Codec.decode(data, classOf[Seal])
        seal.validate(layout.reducers)
        require(seal.archive.isDefined && seal.archive.get.app.startsWith(shuffle.run + "t"),
          "Missing or foreign checkpoint")
        require(seal.first == first && seal.end == first + layout.count(first))
        SavedRange(item, seal, Digest(data))
      }
    }.toVector

  def complete(key: String): Boolean = store.read(s"layout/$key").exists { data =>
    val layout = Codec.decode(data, classOf[Layout])
    val present = store.sealedStarts(key)
    present.size == layout.starts.size && layout.starts.forall(present.contains)
  }

  def invalidate(failure: Throwable): Unit = {
    val messages = Iterator.iterate(failure)(_.getCause).takeWhile(_ != null)
      .map(_.getMessage).mkString("\n")
    """HA_ARCHIVE_FAILED\[(\d+)\]""".r.findAllMatchIn(messages)
      .flatMap(m => used.get(m.group(1).toInt)).take(1).foreach { saved =>
      if (store.invalidate(owner, saved.key, saved.digest, strict)) {
        println(s"HA INVALIDATE ${saved.key} shuffle=${saved.seal.shuffle}")
      }
    }
  }

  private def layoutFor(input: RDD[InternalRow], reducers: Int): Layout = {
    // Only split an exchange whose actual input partitions describe immutable file ranges.
    // Everything else, especially an adaptive shuffle read, is a single generation.
    val parts = input.partitions
    val whole = Layout(parts.length, math.max(1, parts.length), reducers, "")
    if (rangeMaps <= 0 || parts.length <= rangeMaps) whole
    else if (parts.forall(_.isInstanceOf[FilePartition])) {
      val manifest = parts.map(_.asInstanceOf[FilePartition].files.map { f =>
        Seq(f.urlEncodedPath, f.start.toString, f.length.toString, f.fileSize.toString,
          f.modificationTime.toString, f.partitionValues.toString)
      })
      Layout(parts.length, rangeMaps, reducers, Codec.digest(manifest))
    } else {
      // Comet 1.2 serializes the native scan's file offsets, lengths and partition
      // values in each task. Injector names contain ephemeral IDs, so hash the data.
      val native = parts.collect {
        case p: CometExecPartition if p.inputPartitions.isEmpty && p.filePaths.nonEmpty &&
            p.planDataByKey.size == 1 =>
          (p.index, p.filePaths, p.planDataByKey.values.head)
      }
      if (native.length == parts.length) Layout(parts.length, rangeMaps, reducers,
        Codec.digest(native)) else whole
    }
  }

  private def materialize(key: String, layout: Partitioning, child: SparkPlan): Vector[Seal] = {
    val meta = s"layout/$key"
    lazy val rdd = child.execute()
    val previous = store.read(meta).map(Codec.decode(_, classOf[Layout]))
    val spec = previous.getOrElse(layoutFor(rdd, layout.numPartitions))
    require(spec.reducers == layout.numPartitions)
    if (previous.isEmpty) store.record(owner, meta, Codec.encode(spec))
    val hits = ranges(key, spec).map(r => r.seal.first -> r).toMap
    if (hits.size < spec.starts.size) {
      require(layoutFor(rdd, layout.numPartitions) == spec,
        "Physical split assignment changed during recovery")
    }
    val attrs = child.output
    spec.starts.map { first =>
      val saved = hits.get(first) match {
        case Some(hit) =>
          store.retained(owner, hit.seal.winners.length)
          println(s"HA HIT key=$key shuffle=${hit.seal.shuffle} maps=${hit.seal.winners.length} source=archive")
          hit
        case None =>
          val remote = shuffle.writer()
          val count = spec.count(first)
          val id = store.allocate(owner)
          println(s"HA PRODUCE key=$key shuffle=$id first=$first maps=$count child=${child.nodeName}")
          // Register even if every mapper is empty. The remote manager must know the expected
          // number of maps before it can distinguish empty output from an unknown shuffle.
          remote.client.getPartitionLocation(id, count, layout.numPartitions)
          val receipts = new Receipts(count, layout.numPartitions)
          rdd.context.runJob(rdd, (ctx: TaskContext, rows: Iterator[InternalRow]) =>
            CelebornIO.write(remote, id, first, count, layout, attrs, ctx, rows),
            first until (first + count), receipts.accept _)
          val committed = CelebornIO.seal(remote, id, first, layout.numPartitions, receipts)
          val seal = Archive.persist(rdd.context, remote, base, committed, attrs.size, packBytes)
          val data = Codec.encode(seal.durable)
          val item = s"seal/$key/$first"
          store.seal(owner, item, data, count, seal.archive.get.packs.map(_.offsets.last).sum)
          println(s"HA SEALED key=$key shuffle=$id first=$first maps=$count")
          SavedRange(item, seal, Digest(data))
      }
      used.put(saved.seal.shuffle, saved)
      saved.seal
    }.toVector
  }

  def submit(key: String, layout: Partitioning, child: SparkPlan): Future[Vector[Seal]] =
    jobs.computeIfAbsent(key, _ => {
      val session = SparkSession.active
      val sc = session.sparkContext
      val props = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
      Future {
        val old = sc.getLocalProperties
        sc.setLocalProperties(props)
        try session.withActive(materialize(key, layout, child))
        finally sc.setLocalProperties(old)
      }(Recovery.pool)
    })
}

private[ha] object Recovery {
  val pool: ExecutionContext = ExecutionContext.fromExecutor(
    ThreadUtils.newDaemonCachedThreadPool("protected-exchange", 64))
  @volatile var active: Option[Recovery] = None
}

private case class RetainedPartition(index: Int, spec: ShufflePartitionSpec) extends Partition

/** No ShuffleDependency is reachable from this RDD. The replacement scheduler cannot
  * submit the original map stage, including after an executor failure. */
private class RetainedRDD(sc: SparkContext, endpoint: Endpoint, seals: Vector[Seal],
    fields: Int, specs: Array[ShufflePartitionSpec]) extends RDD[InternalRow](sc, Nil) {
  private val storageConf = new org.apache.spark.util.SerializableConfiguration(sc.hadoopConfiguration)
  override def getPartitions: Array[Partition] =
    Array.tabulate(specs.length)(i => RetainedPartition(i, specs(i)))
  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] =
    split.asInstanceOf[RetainedPartition].spec match {
      case CoalescedPartitionSpec(from, end, _) =>
        val reader = new CelebornIO.Reader(endpoint, fields, context, storageConf.value)
        (from until end).iterator.flatMap { reducer =>
          seals.iterator.flatMap(reader.read(_, reducer))
        }
      case unsupported => throw new IllegalArgumentException(s"Unsupported AQE read $unsupported")
    }
}

private case class RetainedInput(sourceKey: String, output: Seq[Attribute]) extends LeafExecNode {
  override protected def doExecute(): RDD[InternalRow] =
    throw new IllegalStateException("A sealed exchange cannot evaluate its input")
}

private case class ProtectedExchange(key: String, override val outputPartitioning: Partitioning,
    child: SparkPlan, shuffleOrigin: ShuffleOrigin, advisoryPartitionSize: Option[Long])
    extends ShuffleExchangeLike {
  @transient private lazy val recovery = Recovery.active.get
  @transient private lazy val job = recovery.submit(key, outputPartitioning, child)
  @transient private lazy val seals = Await.result(job, Duration.Inf)
  override def numPartitions: Int = outputPartitioning.numPartitions
  override def numMappers: Int = seals.map(_.winners.length).sum

  @transient override protected lazy val mapOutputStatisticsFuture: Future[MapOutputStatistics] =
    job.map { groups =>
      if (groups.isEmpty) null
      else new MapOutputStatistics(sparkContext.newShuffleId(),
        Array.tabulate(numPartitions)(i => groups.map(_.totals(i).bytes).sum))
    }(Recovery.pool)

  override def runtimeStatistics: Statistics = {
    val all = seals.iterator.flatMap(_.totals).toVector
    Statistics(all.map(_.bytes).sum, Some(BigInt(all.map(_.rows).sum)))
  }

  override def getShuffleRDD(specs: Array[ShufflePartitionSpec]): RDD[InternalRow] =
    new RetainedRDD(sparkContext, recovery.endpoint, seals, output.size, specs)
  override protected def doExecute(): RDD[InternalRow] =
    getShuffleRDD(Array.tabulate(numPartitions)(i => CoalescedPartitionSpec(i, i + 1)))
  override protected def withNewChildInternal(newChild: SparkPlan): ProtectedExchange =
    copy(child = newChild)
}

private[ha] object Protect extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = Recovery.active match {
    case None => plan
    case Some(recovery) =>
      // A parent has the same computation whether its input has already been sealed,
      // is still a Spark exchange, or was re-planned as an adaptive query stage.
      val keys = new java.util.IdentityHashMap[ShuffleExchangeExec, String]()
      def keyFor(e: ShuffleExchangeExec): String = Option(keys.get(e)).getOrElse {
        val child = e.child.transformDown {
          case nested: ShuffleExchangeExec if eligible(nested) =>
            RetainedInput(keyFor(nested), nested.output)
          case p: ProtectedExchange => RetainedInput(p.key, p.output)
          case s: ShuffleQueryStageExec if s.shuffle.isInstanceOf[ProtectedExchange] =>
            RetainedInput(s.shuffle.asInstanceOf[ProtectedExchange].key, s.output)
        }
        val normalized = e.copy(child = child).canonicalized
        val tree = normalized.treeString(verbose = true, addSuffix = false, maxFields = Int.MaxValue)
          .replaceAll("(?m)\\[plan_id=\\d+\\]$", "")
        val columns = e.output.map(a => (a.dataType.json, a.nullable))
        val jvm = ExprId(0).jvmId.toString
        val expressions = normalized.collect { case p =>
          p.expressions.map(_.toJSON.replace(jvm, "<jvm>"))
        }
        val sources = child.collect { case scan: FileSourceScanExec =>
          (scan.relation.location.rootPaths.map(_.toString), scan.requiredSchema.json,
            scan.output.map(a => (a.name, a.dataType.json)))
        }
        val key = Digest(Codec.encode((recovery.step, tree, columns, expressions, sources)))
        keys.put(e, key)
        key
      }

      plan.transformDown {
        case e: ShuffleExchangeExec if eligible(e) =>
          val key = keyFor(e)
          val input = if (recovery.complete(key)) {
            // EnsureRequirements may insert an exchange with no logical link of its own.
            // AQE finds the link by walking down the original child during stage creation.
            val leaf = RetainedInput(key, e.output)
            leaf.copyTagsFrom(e.child)
            if (leaf.logicalLink.isEmpty) {
              e.child.collectFirst { case p if p.logicalLink.isDefined => p.logicalLink.get }
                .foreach(leaf.setLogicalLink)
            }
            leaf
          } else e.child
          val result = ProtectedExchange(key, e.outputPartitioning, input,
            e.shuffleOrigin, e.advisoryPartitionSize)
          result.copyTagsFrom(e)
          result
      }
  }

  private def eligible(e: ShuffleExchangeExec): Boolean =
    (e.outputPartitioning.isInstanceOf[HashPartitioning] || e.outputPartitioning == SinglePartition) &&
      !e.exists(p => p.isInstanceOf[LocalTableScanExec] ||
        p.expressions.exists(x => !x.deterministic || x.exists(_.isInstanceOf[
        org.apache.spark.sql.catalyst.expressions.SubqueryExpression])))
}

class HAExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectQueryStagePrepRule(_ => Protect)
    extensions.injectColumnar(_ => new ColumnarRule {
      override def preColumnarTransitions: Rule[SparkPlan] = Protect
    })
  }
}
