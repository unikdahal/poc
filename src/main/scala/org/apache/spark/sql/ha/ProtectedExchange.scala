package org.apache.spark.sql.ha

import scala.collection.concurrent.TrieMap
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.concurrent.duration.Duration

import org.apache.spark.{MapOutputStatistics, MapOutputTrackerMaster, Partition, RangePartitioner, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.scheduler.MapStatus
import org.apache.spark.sql.catalyst.expressions.{BoundReference, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.codegen.LazilyGeneratedOrdering
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, ExprId}
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.comet.CometExecPartition
import org.apache.spark.sql.comet.execution.shuffle.{RecoveryBridge, RecoveryPartial, RecoveryReducer}
import org.apache.spark.sql.comet.{CometColumnarToRowExec, CometNativeColumnarToRowExec}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, AdaptiveSparkPlanExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.datasources.FilePartition
import org.apache.spark.sql.execution.exchange.{ShuffleExchangeExec, ShuffleExchangeLike, ShuffleOrigin}
import org.apache.spark.util.ThreadUtils

private[ha] case class Layout(maps: Int, width: Int, reducers: Int, splits: String, native: Boolean = false) {
  require(maps >= 0 && width > 0 && reducers > 0)
  def starts: Range = 0 until maps by width
  def count(first: Int): Int = math.min(width, maps - first)
}

private[ha] object IcebergSplits {
  def digest(parts: Array[Partition]): Option[String] = {
    import org.apache.iceberg.spark.source.RecoveryScanTasks
    import org.apache.spark.sql.execution.datasources.v2.DataSourceRDDPartition
    val hashes = parts.collect { case p: DataSourceRDDPartition if p.inputPartitions.nonEmpty =>
      val tasks = p.inputPartitions.flatMap(RecoveryScanTasks.files)
      if (tasks.size == p.inputPartitions.size) Some(Codec.digest((p.index, tasks))) else None
    }.flatten
    if (hashes.nonEmpty && hashes.length == parts.length) Some(Codec.digest(hashes)) else None
  }
}

private[ha] case class SavedRange(key: String, seal: Seal, digest: String)

/** One instance per SQL step in the supervised driver. Only immutable read metadata goes to tasks. */
private[ha] final class Recovery(val step: String, shuffle: DriverShuffle, store: RunStore,
    owner: Owner, policy: RecoveryPolicy, val required: Boolean, val replay: String) {
  private val strict = policy.strict
  private val pipeline = new RangePipeline(policy)
  def worthwhile(exchange: ShuffleExchangeExec): Boolean =
    required || policy.minBytes == 0 || exchange.child.logicalLink.forall(
      _.stats.sizeInBytes >= policy.minBytes)
  def endpoint: Endpoint = shuffle.writer()
  private val jobs = new java.util.concurrent.ConcurrentHashMap[String, Future[Vector[Seal]]]()
  private val used = TrieMap.empty[Int, SavedRange]
  // Spark 3.5 OptimizeSkewedJoin consults MapOutputTracker by statistics ID.
  // Each indivisible seal is one logical mapper for this read-only size index.
  // No ShuffleDependency exists for these IDs, so Spark never fetches a block
  // or launches a producer through the tracker.
  private val indexes = scala.collection.mutable.ArrayBuffer.empty[(MapOutputTrackerMaster, Int)]
  private var closed = false
  private case class Reservation(key: String, layout: Layout, id: Int,
      registration: Option[RangePipeline.Registration])
  private var early: Option[Reservation] = None
  def statistics(sc: SparkContext, groups: Vector[Seal], reducers: Int): MapOutputStatistics = synchronized {
    require(!closed, "Expired shuffle statistics")
    val id = sc.newShuffleId()
    val env = SparkEnv.get
    val tracker = env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    tracker.registerShuffle(id, groups.length, reducers)
    indexes += ((tracker, id))
    val sizes = Array.fill[Long](reducers)(0L)
    groups.zipWithIndex.foreach { case (group, i) =>
      val bytes = group.totals.map(_.bytes)
      bytes.indices.foreach(r => sizes(r) = Math.addExact(sizes(r), bytes(r)))
      tracker.registerMapOutput(id, i, MapStatus(env.blockManager.blockManagerId, bytes, i.toLong))
    }
    new MapOutputStatistics(id, sizes)
  }
  def close(): Unit = synchronized {
    closed = true
    early.flatMap(_.registration).foreach(_.drain())
    indexes.foreach { case (tracker, id) => tracker.unregisterShuffle(id) }
    indexes.clear()
  }

  @volatile private var admitted = false

  def pinRoots(plan: SparkPlan, required: Boolean): Unit = {
    // Compare only the outermost protected exchanges. A complete exchange correctly
    // hides any number of upstream exchanges on the next attempt.
    def roots(p: SparkPlan): Seq[String] = p match {
      case a: AdaptiveSparkPlanExec => roots(a.initialPlan)
      case e: ProtectedExchange => Seq(e.key)
      case e: SingleReducerExchange => Seq(e.key)
      case _ => p.children.flatMap(roots)
    }
    val initial = plan match {
      case a: AdaptiveSparkPlanExec => a.initialPlan
      case _ => plan
    }
    def covered(p: SparkPlan): Boolean = p match {
      case _: ProtectedExchange | _: SingleReducerExchange => true
      case _ => p.children.nonEmpty && p.children.forall(covered)
    }
    if (required) require(covered(initial),
      s"Step $step has input paths without a protected exchange")
    val names = initial.collect { case p => p.getClass.getSimpleName.stripSuffix("Exec") }
    println(s"HA OPERATORS step=$step names=${names.distinct.mkString(",")}")
    val keys = roots(plan)
    println(s"HA COVERAGE step=$step roots=${keys.size}")
    if (strict && owner.term == 1) {
      // Pin the semantic contract, roots and fixed layout under a single
      // owner fence. Start the service RPC only after that commit returns.
      val sc = SparkSession.active.sparkContext
      val conf = sc.getConf
      val eager = !policy.adaptive && conf.getBoolean("spark.ha.overlapRegistration", true) &&
        conf.getBoolean("spark.ha.earlyRegistration", true)
      val candidate = initial match {
        case a: HashAggregateExec if eager => a.child match {
          case e: SingleReducerExchange if e.supportsColumnar =>
            RecoveryBridge.fixedInputMaps(e.child)
              .filter(n => n > 0 && (policy.width == 0 || n <= policy.width))
              .map(n => e.key -> Layout(n, n, 1, "", native = true))
          case _ => None
        }
        case _ => None
      }
      candidate match {
        case Some((key, layout)) =>
          store.reservePlan(owner, step, replay, Codec.encode(keys), key, Codec.encode(layout)).foreach { id =>
            val pending = RangePipeline.prefetch {
              val remote = shuffle.writer()
              RecoveryMetrics.timed("register") {
                remote.registerSingle(id, layout.maps, sc.isLocal)
              }
            }
            early = Some(Reservation(key, layout, id, pending))
            if (pending.isDefined) RecoveryMetrics.earlyRegistrations.increment()
          }
        case None => store.recordPlan(owner, step, replay, Codec.encode(keys))
      }
    } else if (strict) store.record(owner, s"roots/$step", Codec.encode(keys))
    admitted = true
  }

  private def ranges(key: String, layout: Layout): Vector[SavedRange] = {
    val values = store.readSeals(key)
    require(values.keysIterator.forall(layout.starts.contains), "Unexpected range seal")
    layout.starts.flatMap { first =>
      val item = s"seal/$key/$first"
      values.get(first).map { data =>
        val seal = Codec.decode(data, classOf[Seal])
        seal.validate(layout.reducers)
        require(shuffle.admits(seal.producer), "Foreign or newer Celeborn producer")
        require(seal.first == first && seal.end == first + layout.count(first))
        SavedRange(item, seal, Digest(data))
      }
    }.toVector
  }

  // Keep only the immutable layout and whether the original plan can be
  // pruned. AQE can revisit this decision many times. Work produced by this
  // scope is shared by submit(), never discovered through an older index.
  private val indexesByKey = new java.util.concurrent.ConcurrentHashMap[String, Option[(Layout, Boolean)]]()

  private def previousLayout(key: String): Option[(Layout, Boolean)] =
    if (owner.term == 1) None
    else indexesByKey.computeIfAbsent(key, _ => {
      val (saved, present) = store.exchangeIndex(key)
      require(saved.nonEmpty || present.isEmpty, "Sealed ranges without a layout")
      saved.map { data =>
        val layout = Codec.decode(data, classOf[Layout])
        require(present.forall(layout.starts.contains), "Unexpected range index")
        layout -> (present.size == layout.starts.size)
      }
    })

  def complete(key: String): Option[Layout] =
    previousLayout(key).collect { case (layout, true) => layout }

  def invalidate(failure: Throwable): Unit = {
    val messages = Iterator.iterate(failure)(_.getCause).takeWhile(_ != null)
      .map(_.getMessage).mkString("\n")
    val failurePattern = "HA_LIVE_READ_FAILED"
    (failurePattern + """\[(\d+)\]""").r.findAllMatchIn(messages)
      .flatMap(m => used.get(m.group(1).toInt)).take(1).foreach { saved =>
      RecoveryMetrics.retainedReadFailures.increment()
      if (store.invalidate(owner, saved.key, saved.digest, strict)) {
        println(s"HA INVALIDATE ${saved.key} shuffle=${saved.seal.shuffle}")
      }
    }
  }

  private def layoutFor(input: RDD[_], reducers: Int, pinned: Option[Int]): Layout = {
    // Only split an exchange whose actual input partitions describe immutable file ranges.
    // Everything else, especially an adaptive shuffle read, is a single generation.
    val parts = input.partitions
    val rangeMaps = pinned.getOrElse(if (!policy.adaptive || policy.width == 0) policy.width else {
      val parallelism = input.context.defaultParallelism
      math.min(policy.width, math.max(1, math.ceil(parallelism.toDouble / policy.concurrency).toInt))
    })
    val whole = Layout(parts.length, math.max(1, parts.length), reducers, "")
    if (rangeMaps <= 0 || parts.length <= rangeMaps) whole
    else if (parts.forall(_.isInstanceOf[FilePartition])) {
      val manifest = parts.map(_.asInstanceOf[FilePartition].files.map { f =>
        Seq(f.urlEncodedPath, f.start.toString, f.length.toString, f.fileSize.toString,
          f.modificationTime.toString, f.partitionValues.toString)
      })
      Layout(parts.length, rangeMaps, reducers, Codec.digest(manifest))
    } else {
      IcebergSplits.digest(parts).foreach { hash =>
        return Layout(parts.length, rangeMaps, reducers, hash)
      }
      // Comet 1.2 serializes the native scan's file offsets, lengths and partition
      // values in each task. Injector names contain ephemeral IDs, so hash the data.
      val fused = parts.flatMap(RecoveryBridge.split)
      if (fused.length == parts.length) return Layout(parts.length, rangeMaps, reducers,
        Codec.digest(fused))
      val native = parts.collect {
        case p: CometExecPartition if p.inputPartitions.isEmpty && p.filePaths.nonEmpty &&
            p.planDataByKey.size == 1 =>
          (p.index, p.filePaths, p.planDataByKey.values.head)
      }
      if (native.length == parts.length) Layout(parts.length, rangeMaps, reducers,
        Codec.digest(native)) else whole
    }
  }

  private def materialize(key: String, layout: Partitioning, child: SparkPlan,
      counters: Map[String, SQLMetric]): Vector[Seal] = {
    val start = System.nanoTime()
    val meta = s"layout/$key"
    val native = child match {
      case input: RetainedInput => input.native
      case _ => RecoveryBridge.eligible(child, layout)
    }
    lazy val work = RecoveryBridge.prepare(child, layout)
    lazy val rdd: RDD[_] = if (native) work._1 else child.execute()
    // A range sample is specific to this generation. Never mix its boundaries
    // with an independently sampled partial retry.
    def savedLayout = store.read(meta).map(Codec.decode(_, classOf[Layout]))
    val previous = previousLayout(key).map(_._1)
    lazy val physical = layout match {
      case _: RangePartitioning =>
        Layout(rdd.partitions.length, math.max(1, rdd.partitions.length), layout.numPartitions, "")
      case _ => layoutFor(rdd, layout.numPartitions, previous.map(_.width)).copy(native = native)
    }
    val prepared = early.filter(_.key == key)
    prepared.foreach(p => require(p.layout == physical, "Reserved native input layout changed"))
    val reserved = prepared.map(_.id).orElse {
      if (owner.term == 1 && physical.maps > 0)
        store.reserveLayout(owner, key, Codec.encode(physical)) else None
    }
    val existing = if (owner.term == 1 && reserved.isEmpty && physical.maps > 0)
      Some(savedLayout.getOrElse(throw new IllegalStateException("Missing competing layout")))
    else previous
    val spec = existing.getOrElse(physical)
    require(spec.reducers == layout.numPartitions && spec.native == native,
      "Physical shuffle format changed during recovery")
    if (existing.isEmpty && reserved.isEmpty) store.record(owner, meta, Codec.encode(spec))
    val hits = if (reserved.isDefined) Map.empty[Int, SavedRange]
      else ranges(key, spec).map(r => r.seal.first -> r).toMap
    if (hits.nonEmpty) store.retained(owner, hits.valuesIterator.map(_.seal.winners.length).sum)
    if (hits.size < spec.starts.size) {
      require(physical == spec,
        "Physical split assignment changed during recovery")
    }
    val attrs = child.output
    val bounds = layout match {
      case RangePartitioning(orders, n) if hits.size < spec.starts.size =>
        val sample = rdd.asInstanceOf[RDD[InternalRow]].mapPartitions { rows =>
          val project = UnsafeProjection.create(orders.map(_.child), attrs)
          rows.map(row => (project(row).copy(): InternalRow, 0))
        }
        implicit val ordering: Ordering[InternalRow] = new LazilyGeneratedOrdering(
          orders.zipWithIndex.map { case (o, i) =>
            o.copy(child = BoundReference(i, o.dataType, o.nullable))
          })
        Some(new RangePartitioner[InternalRow, Int](n, sample, ascending = true,
          samplePointsPerPartitionHint = org.apache.spark.sql.internal.SQLConf.get.rangeExchangeSampleSizePerPartition))
      case _ => None
    }
    val format = if (native) "comet-ipc" else "spark-row"
    val sc = SparkSession.active.sparkContext
    val overlap = sc.getConf.getBoolean("spark.ha.overlapRegistration", true)
    val finished = pipeline.run(spec.starts, SparkSession.active) { first =>
      val saved = hits.get(first) match {
        case Some(hit) =>
          println(s"HA HIT key=$key shuffle=${hit.seal.shuffle} maps=${hit.seal.winners.length} source=celeborn format=$format producer=${hit.seal.producer}")
          hit
        case None =>
          val count = spec.count(first)
          val seal = pipeline.produce {
            val remote = RecoveryMetrics.timed("manager")(shuffle.writer())
            val id = if (first == 0) reserved.getOrElse(store.allocate(owner)) else store.allocate(owner)
            println(s"HA PRODUCE key=$key shuffle=$id first=$first maps=$count child=${child.nodeName} format=$format")
            val receipts = new Receipts(count, layout.numPartitions)
            val reducers = layout.numPartitions
            def produce(): Unit = RecoveryMetrics.timed("producer") {
              if (native) {
                val (input, writer) = work
                // Comet caches prepared scan data by Spark shuffle ID in each
                // executor JVM. Journal IDs restart at one for every operation.
                val planId = input.context.newShuffleId()
                // A single registered primary is small enough to include in the
                // task binary. Never capture a table of destinations per task.
                val route = if (remote.taskRoutes && !input.context.isLocal &&
                    reducers == 1 && prepared.flatMap(_.registration).isDefined) {
                  val registered = RecoveryMetrics.timed("route_wait")(remote.singleRoute(id, count))
                  RecoveryMetrics.taskRoutes.increment()
                  Some(registered)
                } else None
                input.context.runJob(input,
                  (ctx: TaskContext, blocks: Iterator[Product2[Int, ColumnarBatch]]) =>
                    NativeFrames.write(writer, planId, remote, id, first,
                      count, reducers, ctx, blocks, route),
                  first until (first + count), receipts.accept _)
              } else {
                rdd.context.runJob(rdd.asInstanceOf[RDD[InternalRow]],
                  (ctx: TaskContext, rows: Iterator[InternalRow]) =>
                    CelebornIO.write(remote, id, first, count, layout, attrs, ctx, rows, bounds),
                  first until (first + count), receipts.accept _)
              }
            }
            prepared.flatMap(_.registration) match {
              case Some(pending) => pending.during(produce())
              case None => RangePipeline.registered(overlap) {
                RecoveryMetrics.timed("register") {
                  remote.client.getPartitionLocation(id, count, reducers)
                  ()
                }
              }(produce())
            }
            RecoveryMetrics.timed("commit") {
              // Both runJob and registration have returned successfully. Never
              // submit a partial result vector from inside the Spark listener.
              if (remote.schedulerWinners) shuffle.elect(remote, id, receipts.attempts)
              receipts.commit(remote, id, first)
            }
          }
          val id = seal.shuffle
          val data = Codec.encode(seal)
          val item = s"seal/$key/$first"
          RecoveryMetrics.timed("seal") {
            store.seal(owner, item, data, count, 0L)
          }
          val logicalBytes = seal.totals.iterator.map(_.bytes).sum
          RecoveryMetrics.retainedLogicalBytes.add(logicalBytes)
          println(s"HA SEALED key=$key shuffle=$id first=$first maps=$count bytes=$logicalBytes producer=${seal.producer}")
          SavedRange(item, seal, Digest(data))
      }
      used.put(saved.seal.shuffle, saved)
      saved.seal
    }.toVector
    val reused = hits.valuesIterator.map(_.seal.winners.length.toLong).sum
    RecoveryMetrics.producedMaps.add(spec.maps.toLong - reused)
    RecoveryMetrics.restoredMaps.add(reused)
    counters("mapsProduced").set(spec.maps.toLong - reused)
    counters("mapsReused").set(reused)
    counters("materializationTime").set((System.nanoTime() - start) / 1000000L)
    SQLMetrics.postDriverMetricUpdates(sc, sc.getLocalProperty(SQLExecution.EXECUTION_ID_KEY),
      counters.values.toSeq)
    finished
  }

  def submit(key: String, layout: Partitioning, child: SparkPlan,
      counters: Map[String, SQLMetric]): Future[Vector[Seal]] = {
    require(admitted, "Cannot start a protected exchange before plan admission")
    // The single terminal reader immediately awaits this exact producer.
    // Publish its promise before running, then release the map lock. Running
    // inside computeIfAbsent would hold a hash bucket across Spark and JDBC.
    // The caller already has the correct session, SQL ID and job group.
    if (early.exists(_.key == key)) {
      val completion = Promise[Vector[Seal]]()
      val current = jobs.putIfAbsent(key, completion.future)
      if (current != null) return current
      try {
        val groups = RecoveryMetrics.timed("materialize")(materialize(key, layout, child, counters))
        completion.success(groups)
        return completion.future
      } catch {
        case t: Throwable =>
          completion.tryFailure(t)
          throw t
      }
    }
    jobs.computeIfAbsent(key, _ => {
      val session = SparkSession.active
      val sc = session.sparkContext
      val props = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
      Future {
        val old = sc.getLocalProperties
        sc.setLocalProperties(props)
        try session.withActive {
          RecoveryMetrics.timed("materialize")(materialize(key, layout, child, counters))
        }
        finally sc.setLocalProperties(old)
      }(Recovery.pool)
    })
  }
}

private[ha] object Recovery {
  val pool: ExecutionContext = ExecutionContext.fromExecutor(
    ThreadUtils.newDaemonCachedThreadPool("protected-exchange", 64))
}

private[ha] case class RetainedPartition(index: Int, spec: ShufflePartitionSpec) extends Partition {
  def slices(seals: Vector[Seal]): Iterator[(Seal, Int)] = spec match {
    case CoalescedPartitionSpec(from, end, _) =>
      seals.iterator.flatMap(s => (from until end).iterator.map(r => s -> r))
    case PartialReducerPartitionSpec(r, start, end, _) =>
      require(start >= 0 && end > start && end <= seals.length)
      seals.iterator.slice(start, end).map(_ -> r)
    case other => throw new IllegalArgumentException(s"Unsupported AQE read $other")
  }
}

/** No ShuffleDependency is reachable from this RDD. The replacement scheduler cannot
  * submit the original map stage, including after an executor failure. */
private class RetainedRDD(sc: SparkContext, endpoint: Endpoint, seals: Vector[Seal],
    fields: Int, specs: Array[ShufflePartitionSpec]) extends RDD[InternalRow](sc, Nil) {
  override def getPartitions: Array[Partition] =
    Array.tabulate(specs.length)(i => RetainedPartition(i, specs(i)))
  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] = {
    val reader = new CelebornIO.Reader(endpoint, fields, context)
    split.asInstanceOf[RetainedPartition].slices(seals).flatMap {
      case (seal, reducer) => reader.read(seal, reducer)
    }
  }
}

private case class RetainedInput(sourceKey: String, output: Seq[Attribute], native: Boolean = false)
    extends LeafExecNode {
  override def supportsColumnar: Boolean = native
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    throw new IllegalStateException("A sealed exchange cannot evaluate its input")
  override protected def doExecute(): RDD[InternalRow] =
    throw new IllegalStateException("A sealed exchange cannot evaluate its input")
}

private case class ProtectedExchange(scope: String, key: String, override val outputPartitioning: Partitioning,
    child: SparkPlan, shuffleOrigin: ShuffleOrigin, advisoryPartitionSize: Option[Long])
    extends ShuffleExchangeLike {
  override lazy val supportsColumnar: Boolean = child match {
    case p: RetainedInput => p.native
    case _ => RecoveryBridge.eligible(child, outputPartitioning)
  }
  @transient private lazy val recovery = QueryScopes.resolve(scope)
  override lazy val metrics: Map[String, SQLMetric] = Map(
    "mapsProduced" -> SQLMetrics.createMetric(sparkContext, "HA maps produced"),
    "mapsReused" -> SQLMetrics.createMetric(sparkContext, "HA maps reused"),
    "materializationTime" -> SQLMetrics.createTimingMetric(sparkContext, "HA materialization time"))
  @transient private lazy val job = recovery.submit(key, outputPartitioning, child, metrics)
  @transient private lazy val seals = Await.result(job, Duration.Inf)
  override def numPartitions: Int = outputPartitioning.numPartitions
  override def numMappers: Int = seals.length

  @transient override protected lazy val mapOutputStatisticsFuture: Future[MapOutputStatistics] =
    job.map { groups =>
      if (groups.isEmpty) null
      else recovery.statistics(sparkContext, groups, numPartitions)
    }(Recovery.pool)

  override def runtimeStatistics: Statistics = {
    val all = seals.iterator.flatMap(_.totals).toVector
    Statistics(all.map(_.bytes).sum,
      if (supportsColumnar) None else Some(BigInt(all.map(_.rows).sum)))
  }

  private def specs: Array[ShufflePartitionSpec] =
    Array.tabulate(numPartitions)(i => CoalescedPartitionSpec(i, i + 1))

  override def getShuffleRDD(partitions: Array[ShufflePartitionSpec]): RDD[_] = {
    val groups = seals // open the writer, if needed, before capturing the reader endpoint
    if (supportsColumnar) {
      new NativeFrames.Batches(sparkContext, recovery.endpoint, groups,
        RecoveryBridge.schema(output), partitions)
    } else new RetainedRDD(sparkContext, recovery.endpoint, groups, output.size, partitions)
  }
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    getShuffleRDD(specs).asInstanceOf[RDD[ColumnarBatch]]
  override protected def doExecute(): RDD[InternalRow] =
    if (supportsColumnar) ColumnarToRowExec(this).execute()
    else getShuffleRDD(specs).asInstanceOf[RDD[InternalRow]]
  override protected def withNewChildInternal(newChild: SparkPlan): ProtectedExchange =
    copy(child = newChild)
}

/** A terminal merge with one physical reducer has no join strategy, skew
  * split, local read or partition coalescing decision left for AQE. Keep the
  * same protected producer and reader, without publishing a virtual shuffle
  * to MapOutputTracker and re-optimizing the logical query between them. */
private case class SingleReducerExchange(scope: String, key: String,
    override val outputPartitioning: Partitioning, child: SparkPlan, partial: Option[RecoveryPartial])
    extends UnaryExecNode {
  require(outputPartitioning.numPartitions == 1)
  @transient private lazy val stage = ProtectedExchange(scope, key, outputPartitioning, child,
    org.apache.spark.sql.execution.exchange.ENSURE_REQUIREMENTS, None)
  override def output: Seq[Attribute] = child.output
  override def supportsColumnar: Boolean = stage.supportsColumnar
  override lazy val metrics: Map[String, SQLMetric] = stage.metrics
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = stage.executeColumnar()
  override protected def doExecute(): RDD[InternalRow] = stage.execute()
  override protected def withNewChildInternal(next: SparkPlan): SingleReducerExchange = copy(child = next)
}

/** Apply only to a terminal merge or materialized AQE read after normal Comet
  * conversion. Keep AQE's exact partition specs and the exchange's seal checks. */
private[ha] final class FinalizeRetained(session: SparkSession) extends Rule[SparkPlan] {
  private def retained(read: SparkPlan, scope: String): Boolean = read match {
    case p: SingleReducerExchange => p.scope == scope && p.supportsColumnar
    case a: AQEShuffleReadExec => retained(a.child, scope)
    case s: ShuffleQueryStageExec if s.isMaterialized => s.plan match {
      case p: ProtectedExchange => p.scope == scope && p.supportsColumnar
      case _ => false
    }
    case _ => false
  }

  override def apply(plan: SparkPlan): SparkPlan = plan match {
    case agg: HashAggregateExec => agg.child match {
      // Comet replaces Spark's transition when the native partial is visible
      // below the read. A coalesced AQE stage can hide that same producer.
      case c: ColumnarToRowTransition if (c.isInstanceOf[ColumnarToRowExec] ||
          c.isInstanceOf[CometColumnarToRowExec] || c.isInstanceOf[CometNativeColumnarToRowExec]) &&
          QueryScopes.current(session).exists(p => retained(c.child, p._1)) =>
        val read = c.child
        val native = agg.copy(child = read)
        val partial = read match {
          case single: SingleReducerExchange => single.partial
          case _ => None
        }
        RecoveryReducer.plan(native, partial).map { op =>
          val result = RetainedFinalAggregate(read, agg.output, agg.outputPartitioning, op)
          result.copyTagsFrom(agg)
          CometColumnarToRowExec(result)
        }.getOrElse(plan)
      case _ => plan
    }
    case _ => plan
  }
}

private case class RetainedFinalAggregate(child: SparkPlan, output: Seq[Attribute],
    override val outputPartitioning: Partitioning, reducer: RecoveryReducer) extends UnaryExecNode {
  override def supportsColumnar: Boolean = true
  override def producedAttributes: AttributeSet = AttributeSet(output) -- child.outputSet
  override lazy val metrics: Map[String, SQLMetric] = reducer.metrics
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    child.executeColumnar().asInstanceOf[NativeFrames.Batches].aggregate(reducer)
  override protected def doExecute(): RDD[InternalRow] = CometColumnarToRowExec(this).execute()
  override protected def withNewChildInternal(next: SparkPlan): RetainedFinalAggregate =
    copy(child = next)
}

private[ha] final class Protect(session: SparkSession) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = QueryScopes.current(session) match {
    case None =>
      // Optional ordinary-session optimization. No scope, journal, or private
      // writer. Spark and Comet still own this shuffle end to end.
      val conf = session.sessionState.conf
      if (conf.getConfString("spark.sql.ha.ordinary.adaptiveFanout.enabled", "false").toBoolean)
        RetainedFanout(plan, conf)
      else plan
    case Some((token, recovery)) =>
      // A parent has the same computation whether its input has already been sealed,
      // is still a Spark exchange, or was re-planned as an adaptive query stage.
      val keys = new java.util.IdentityHashMap[ShuffleExchangeExec, String]()
      def keyFor(e: ShuffleExchangeExec): String = Option(keys.get(e)).getOrElse(RecoveryMetrics.timed("fingerprint") {
        val child = e.child.transformDown {
          case nested: ShuffleExchangeExec if eligible(nested) && recovery.worthwhile(nested) =>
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
      })

      // A hint may force a broadcast despite the required-coverage thresholds.
      // Materialize its build input before collecting the broadcast. Rebuild the
      // executor-local broadcast from the seal on each driver.
      val prepared = if (!recovery.required) plan else plan.transformUp {
        case b: org.apache.spark.sql.execution.exchange.BroadcastExchangeLike
            if !b.child.exists {
              case _: ProtectedExchange | _: ShuffleExchangeLike | _: ShuffleQueryStageExec => true
              case _ => false
            } =>
          val materialized = ShuffleExchangeExec(SinglePartition, b.child)
          materialized.copyTagsFrom(b.child)
          b.withNewChildren(Seq(materialized))
      }
      val sized = if (recovery.required) RetainedFanout(prepared, session.sessionState.conf) else prepared
      // RetainedFanout only rewrites a direct file scan -> partial -> final.
      // Never apply the shortcut to an arbitrary one-partition child.
      val terminal = if (sized ne prepared) Some(sized.children.head) else None
      sized.transformDown {
        case e: ShuffleExchangeExec if eligible(e) && recovery.worthwhile(e) =>
          val single = e.outputPartitioning.numPartitions == 1 && terminal.exists(_ eq e)
          val key = if (!single) keyFor(e) else RecoveryMetrics.timed("terminal_fingerprint") {
            TerminalFingerprint(recovery.step, recovery.replay, e)
          }.getOrElse(keyFor(e))
          val input = recovery.complete(key).map { layout =>
            // EnsureRequirements may insert an exchange with no logical link of its own.
            // AQE finds the link by walking down the original child during stage creation.
            val leaf = RetainedInput(key, e.output, layout.native)
            leaf.copyTagsFrom(e.child)
            if (leaf.logicalLink.isEmpty) {
              e.child.collectFirst { case p if p.logicalLink.isDefined => p.logicalLink.get }
                .foreach(leaf.setLogicalLink)
            }
            leaf
          }.getOrElse(e.child)
          val result = if (single) {
            // A complete native seal attests to this exact partial aggregate.
            // Preserve its buffer description for Comet, never its file scan.
            val partial = (input, e.child) match {
              case (r: RetainedInput, a: HashAggregateExec) if r.native =>
                RecoveryReducer.describe(a.copy(child = RetainedInput(key, a.child.output)))
              case _ => None
            }
            SingleReducerExchange(token, key, e.outputPartitioning, input, partial)
          } else ProtectedExchange(token, key, e.outputPartitioning, input,
            e.shuffleOrigin, e.advisoryPartitionSize)
          result.copyTagsFrom(e)
          result
      }
  }

  private def eligible(e: ShuffleExchangeExec): Boolean =
    (e.outputPartitioning.isInstanceOf[HashPartitioning] ||
      e.outputPartitioning.isInstanceOf[RangePartitioning] || e.outputPartitioning == SinglePartition) &&
      !e.exists(p => p.isInstanceOf[LocalTableScanExec] ||
        p.expressions.exists(x => !x.deterministic || x.exists(_.isInstanceOf[
        org.apache.spark.sql.catalyst.expressions.SubqueryExpression])))
}

class HAExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = RecoverySQL.install(extensions)
}
