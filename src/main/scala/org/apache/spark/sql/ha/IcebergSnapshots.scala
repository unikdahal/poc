package org.apache.spark.sql.ha

import java.net.URI
import java.nio.file.Paths
import java.util.Locale

import scala.collection.mutable

import org.apache.iceberg.{BaseTable, SchemaParser, Table}
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.spark.SparkCatalog
import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{PlanWithUnresolvedIdentifier, RelationTimeTravel, UnresolvedRelation}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

private[ha] case class IcebergPin(name: String, uuid: String, snapshotId: Long, schemaId: Int,
    schemaDigest: String, manifestDigest: String)

object IcebergSnapshots {
  private val prefix = "spark.sql.catalog."
  private val plugin = classOf[SparkCatalog].getName
  private val simpleName = "[a-zA-Z_][a-zA-Z0-9_-]*"

  /** The job properties already form part of the immutable request hash. Only pass a
    * credential file path to Spark. The REST auth manager reads it on the driver.
    */
  def configure(conf: SparkConf, options: Map[String, String]): Unit = {
    val local = options.get("mode").contains("local")
    options.foreach {
      case (key, value) if key.startsWith(prefix) && value == plugin =>
        val name = key.stripPrefix(prefix)
        require(name.matches(simpleName) && !name.equalsIgnoreCase("spark_catalog"),
          "Use a named Iceberg SparkCatalog")
        def setting(k: String): String = options.get(s"$key.$k").filter(_.nonEmpty)
          .getOrElse(throw new IllegalArgumentException(s"Missing $key.$k"))
        val keys = options.keys.filter(_.startsWith(key + "."))
          .map(_.substring(key.length + 1).toLowerCase(Locale.ROOT)).toList
        require(keys.distinct.size == keys.size && !keys.contains("catalog-impl") &&
          !keys.contains("cache-enabled"), "Use unique catalog properties and the HA cache policy")
        setting("warehouse")
        setting("type") match {
          case "hadoop" => require(local, "HadoopCatalog is for local tests only")
          case "rest" =>
            val forbidden = Set("credential", "token", "header.authorization", "rest.auth.type",
              "rest.sigv4-enabled", "s3.access-key-id", "s3.secret-access-key", "s3.session-token")
            require(!keys.exists(forbidden),
              "Use a mounted Polaris credential file and delegated storage credentials")
            Seq("uri", "oauth2-server-uri").foreach { k =>
              val uri = new URI(setting(k))
              val loopback = local && uri.getScheme == "http" && uri.getHost == "127.0.0.1"
              require((uri.getScheme == "https" || loopback) && uri.getHost != null &&
                uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null,
                s"Supply an HTTPS $key.$k without embedded credentials")
            }
            require(Paths.get(setting("credential-file")).isAbsolute,
              "Mount the Polaris credential file at an absolute path")
            setting("scope")
            conf.set(s"$key.rest.auth.type", classOf[IcebergPolarisAuth].getName)
          case _ => throw new IllegalArgumentException("Use an Iceberg REST catalog")
        }
        conf.set(s"$key.cache-enabled", "false")
      case _ =>
    }
  }

  /** Resolve each table once per query. Fresh relation attributes on every occurrence
    * preserve Spark's normal self-join and multipart column qualification behavior.
    */
  def bind(plan: LogicalPlan, spark: SparkSession, store: RunStore, owner: Owner, step: String,
      options: Map[String, String]): LogicalPlan = {
    // Seal the set before execution so loss of a table record cannot turn a retry
    // into a fresh admission. Keep table pins run-wide across named steps.
    val queryKey = s"iceberg-inputs/$step"
    val fresh = !options.contains("icebergTagRetentionSeconds") && store.takeFreshOperation(owner)
    lazy val admitted = store.read(queryKey).isDefined
    val pins = mutable.ArrayBuffer.empty[IcebergPin]
    val bound = resolve(plan, spark, options) { (name, table) =>
      val pin = if (fresh) describe(name, table, None)
        else verifySnapshot(name, table, store, owner, admitted)
      options.get("icebergTagRetentionSeconds").foreach { value =>
        protect(table, pin, store.status.application, value.toLong)
      }
      pins += pin
      println(s"HA ICEBERG step=$step table=$name uuid=${pin.uuid} snapshot=${pin.snapshotId}")
      pin.snapshotId
    }
    if (pins.nonEmpty) {
      val identity = Codec.digest(pins.sortBy(_.name).toVector)
      if (fresh && pins.size == 1) {
        val pin = pins.head
        store.recordPair(owner, "iceberg/" + Digest(pin.name), Codec.encode(pin), queryKey, identity)
      } else {
        if (fresh) pins.foreach(p => store.record(owner, "iceberg/" + Digest(p.name), Codec.encode(p)))
        store.record(owner, queryKey, identity)
      }
    }
    bound
  }

  /** Direct snapshot binding for a single provisional read. No durable pin or
    * catalog mutation. Losing this plan requires a new query at the then-current snapshot. */
  private[ha] def current(plan: LogicalPlan, spark: SparkSession,
      options: Map[String, String]): LogicalPlan = resolve(plan, spark, options) { (_, table) =>
    Option(table.currentSnapshot()).getOrElse(
      throw new IllegalArgumentException("No committed Iceberg snapshot")).snapshotId()
  }

  private def resolve(plan: LogicalPlan, spark: SparkSession, options: Map[String, String])
      (snapshot: (String, Table) => Long): LogicalPlan = {
    // These nodes hide relation names outside the normal children traversal.
    plan.collectWithSubqueries {
      case _: RelationTimeTravel | _: PlanWithUnresolvedIdentifier | _: UnresolvedWith =>
        throw new IllegalArgumentException("Recovery requires direct table references")
      case _ => ()
    }
    val relations = mutable.Map.empty[Seq[String], DataSourceV2Relation]
    plan.transformDownWithSubqueries {
      case r: UnresolvedRelation if r.multipartIdentifier.size > 1 =>
        val parts = r.multipartIdentifier
        require(parts.size == 3 && parts.forall(_.matches(simpleName)) &&
          options.get(prefix + parts.head).contains(plugin) && !r.isStreaming && r.options.isEmpty,
          "Use a configured Iceberg catalog.namespace.table without read options")
        val relation = relations.getOrElseUpdate(parts, {
          val catalog = spark.sessionState.catalogManager.catalog(parts.head).asInstanceOf[SparkCatalog]
          val id = Identifier.of(Array(parts(1)), parts.last)
          val table = catalog.icebergCatalog().loadTable(TableIdentifier.of(parts(1), parts.last))
          require(table.isInstanceOf[BaseTable], "Only Iceberg base tables can be pinned")
          val name = parts.mkString(".")
          // Use the exact verified table instance. A second name resolution or an eager
          // refresh at scan planning could race a catalog drop and recreation.
          val pinned = new SparkTable(table, Long.box(snapshot(name, table)), false)
          DataSourceV2Relation.create(pinned, Some(catalog), Some(id))
        })
        SubqueryAlias(parts, relation.newInstance())
    }
  }

  private def verifySnapshot(name: String, table: Table, store: RunStore, owner: Owner,
      admitted: Boolean): IcebergPin = {
    val key = "iceberg/" + Digest(name)
    val previous = store.read(key).map(Codec.decode(_, classOf[IcebergPin]))
    require(!admitted || previous.isDefined, s"Missing Iceberg pin for $name")
    val pin = describe(name, table, previous)
    store.record(owner, key, Codec.encode(pin))
    pin
  }

  private def describe(name: String, table: Table, previous: Option[IcebergPin]): IcebergPin = {
    val uuid = Option(table.uuid()).getOrElse(
      throw new IllegalArgumentException(s"Missing Iceberg table UUID for $name")).toString
    require(previous.forall(p => p.name == name && p.uuid == uuid),
      s"Iceberg table identity changed for $name")
    val snapshot = previous match {
      case Some(pin) => Option(table.snapshot(pin.snapshotId)).getOrElse(
        throw new IllegalStateException(s"Pinned Iceberg snapshot ${pin.snapshotId} missing for $name"))
      case None => Option(table.currentSnapshot()).getOrElse(
        throw new IllegalArgumentException(s"No committed Iceberg snapshot for $name"))
    }
    require(snapshot.schemaId() != null && snapshot.manifestListLocation() != null,
      s"Iceberg snapshot requires a manifest list and schema ID for $name")
    val schema = Option(table.schemas().get(snapshot.schemaId())).getOrElse(
      throw new IllegalStateException(s"Historical Iceberg schema missing for $name"))
    val pin = IcebergPin(name, uuid, snapshot.snapshotId(), schema.schemaId(),
      Digest(SchemaParser.toJson(schema)), Digest(snapshot.manifestListLocation()))
    require(previous.forall(_ == pin), s"Iceberg snapshot metadata changed for $name")
    pin
  }

  // Iceberg ages tags from the referenced SNAPSHOT timestamp. A fixed max-ref-age
  // would immediately expire a new pin of a sufficiently old table.
  private[ha] def protect(table: Table, pin: IcebergPin, application: String, seconds: Long): Unit = {
    require(seconds >= 60 && seconds <= 365L * 86400, "Invalid icebergTagRetentionSeconds")
    val tag = "ha_read_" + Digest(application + "/" + pin.name)
    val age = math.max(0L, System.currentTimeMillis() - table.snapshot(pin.snapshotId).timestampMillis())
    val ttl = Math.addExact(age, seconds * 1000)
    val existing = Option(table.refs().get(tag))
    existing.foreach(ref => require(ref.isTag && ref.snapshotId() == pin.snapshotId,
      "Conflicting Iceberg retention tag"))
    if (existing.isEmpty || existing.exists(ref => Option(ref.maxRefAgeMs()).exists(_.longValue < ttl))) {
      val update = table.manageSnapshots()
      if (existing.isEmpty) update.createTag(tag, pin.snapshotId)
      // Add a bounded renewal window to avoid a new catalog commit on each retry.
      val renewed = Math.addExact(ttl, math.min(3600000L, seconds * 100L))
      update.setMaxRefAgeMs(tag, renewed).commit()
      table.refresh()
      val ref = table.refs().get(tag)
      require(table.uuid().toString == pin.uuid && ref != null && ref.isTag &&
        ref.snapshotId() == pin.snapshotId && Option(ref.maxRefAgeMs()).forall(_.longValue >= ttl),
        "Catalog did not preserve the Iceberg retention tag")
    }
  }

  def isBound(relation: DataSourceV2Relation): Boolean = relation.table match {
    case table: SparkTable => table.snapshotId() != null && table.branch() == null &&
      table.table().isInstanceOf[BaseTable] && relation.options.isEmpty
    case _ => false
  }
}
