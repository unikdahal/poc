package org.apache.spark.sql.ha

import scala.collection.JavaConverters._
import org.apache.iceberg.{BaseTable, DataOperations, Snapshot, TableProperties}
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.spark.SparkCatalog
import org.apache.iceberg.spark.source.SparkTable
import org.apache.iceberg.util.WapUtil
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.AppendData
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

private[ha] case class PendingAppend(table: String, uuid: String, staged: Long, wap: String)
private[ha] case class PublishedAppend(table: String, uuid: String, snapshot: Long, tag: String)

/** Spark stages data with Iceberg write-audit-publish. PostgreSQL elects exactly
  * one staged snapshot. Promotion of that snapshot and creation of the durable
  * result tag are a single catalog transaction. No Spark action runs under a
  * database lock. A lost catalog acknowledgement is resolved by reading the tag. */
private[ha] final class IcebergAppend(spark: SparkSession, db: RunStore, owner: Owner,
    name: String, step: String, settings: Map[String, String]) {
  private val parts = name.split("\\.", -1)
  require(parts.length == 3 && parts.forall(_.matches("[a-zA-Z_][a-zA-Z0-9_-]*")) &&
    settings.get("spark.sql.catalog." + parts.head).contains(classOf[SparkCatalog].getName),
    "Use icebergOutput=catalog.namespace.table with a configured SparkCatalog")
  private val catalog = spark.sessionState.catalogManager.catalog(parts.head).asInstanceOf[SparkCatalog]
  private val id = TableIdentifier.of(parts(1), parts.last)
  private val table = catalog.icebergCatalog().loadTable(id).asInstanceOf[BaseTable]
  private val uuid = table.uuid().toString
  private val tag = "ha_write_" + Digest(db.status.application + "/" + step)
  db.record(owner, "iceberg-target", Codec.encode((name, uuid)))
  private def refresh(): Unit = {
    table.refresh()
    require(table.uuid().toString == uuid && catalog.icebergCatalog().loadTable(id).uuid().toString == uuid,
      "Iceberg output was replaced")
  }

  private def staged: Option[Snapshot] = table.snapshots().asScala.find(s =>
    tag == WapUtil.stagedWapId(s) && s.operation() == DataOperations.APPEND)

  def stage(data: DataFrame): PendingAppend = {
    refresh()
    require("true".equalsIgnoreCase(table.properties().get(TableProperties.WRITE_AUDIT_PUBLISH_ENABLED)),
      "Set write.wap.enabled=true on the Iceberg output")
    require(spark.conf.getOption("spark.wap.id").isEmpty &&
      spark.conf.getOption("spark.wap.branch").isEmpty && (data.sparkSession eq spark),
      "Iceberg append requires a dedicated session without another WAP target")
    spark.conf.set("spark.wap.id", tag)
    try {
      // Bind the exact UUID-checked table instead of resolving its name a second time.
      val relation = DataSourceV2Relation.create(new SparkTable(table, false), None, None)
      Dataset.ofRows(spark, AppendData.byName(relation, data.logicalPlan)).collect()
    } finally spark.conf.unset("spark.wap.id")
    refresh()
    elect(staged.getOrElse(throw new IllegalStateException("Missing staged Iceberg append")))
  }

  private def elect(snapshot: Snapshot): PendingAppend = {
    val decision = PendingAppend(name, uuid, snapshot.snapshotId(), tag)
    db.record(owner, IcebergAppend.Intent, Codec.encode(decision))
    decision
  }

  /** A stage persisted just before driver death can also be elected on retry. */
  def recover(): Option[PendingAppend] = {
    refresh()
    db.read(IcebergAppend.Intent).map(Codec.decode(_, classOf[PendingAppend])).orElse(staged.map(elect))
  }

  private[ha] def promote(decision: PendingAppend): PublishedAppend = {
    require(decision.table == name && decision.uuid == uuid && decision.wap == tag)
    db.record(owner, IcebergAppend.Intent, Codec.encode(decision))
    refresh()
    if (!table.refs().containsKey(tag)) {
      val snapshot = table.snapshot(decision.staged)
      require(snapshot != null && tag == WapUtil.stagedWapId(snapshot) &&
        snapshot.operation() == DataOperations.APPEND, "Missing or invalid Iceberg WAP snapshot")
      val txn = table.newTransaction()
      txn.manageSnapshots().cherrypick(decision.staged).commit()
      val published = txn.table().currentSnapshot().snapshotId()
      txn.manageSnapshots().createTag(tag, published).commit()
      txn.commitTransaction()
      refresh()
    }
    val marker = table.refs().get(tag)
    require(marker != null && marker.isTag, "Missing Iceberg commit marker")
    val result = table.snapshot(marker.snapshotId())
    require(result != null && result.operation() == DataOperations.APPEND &&
      ((result.snapshotId() == decision.staged && tag == WapUtil.stagedWapId(result)) ||
        tag == WapUtil.publishedWapId(result)), "Conflicting Iceberg commit marker")
    PublishedAppend(name, uuid, result.snapshotId(), tag)
  }

  def publish(decision: PendingAppend): Unit = {
    val result = promote(decision)
    db.publish(owner, step, Codec.encode(result), last = true)
    println(s"HA COMMIT step=$step term=${owner.term} iceberg=$name snapshot=${result.snapshot}")
  }
}

private[ha] object IcebergAppend {
  val Intent = "iceberg-publish"
}
