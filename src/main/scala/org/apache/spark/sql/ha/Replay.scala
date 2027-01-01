package org.apache.spark.sql.ha

import java.util.{Locale, TimeZone}

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, FunctionRegistry, PlanWithUnresolvedIdentifier, RelationTimeTravel, TableFunctionRegistry, UnresolvedFunction, UnresolvedRelation, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, ExprId, Expression, Literal, UserDefinedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan, Range, UnresolvedWith}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, InMemoryFileIndex, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types._

/** The replay contract is a bag of typed rows. Planner choices, physical task
  * order and the order of peers in ORDER BY are not part of that contract. */
private[ha] object Replay {
  // Check the *unresolved* call too. Analysis can evaluate foldable expressions
  // (e.g. range arguments) or look up a persistent function in a remote catalog.
  private val functions = Set(
    "count", "count_if", "sum", "min", "max", "avg", "mean", "bool_and", "bool_or",
    "every", "some", "bit_and", "bit_or", "bit_xor", "grouping", "grouping_id",
    "if", "coalesce", "ifnull", "nvl", "nvl2", "nullif", "isnull", "isnotnull",
    "isnan", "nanvl", "greatest", "least", "abs", "ceil", "ceiling", "floor",
    "round", "bround", "sign", "signum", "pmod", "mod", "positive", "negative",
    "int", "bigint", "smallint", "tinyint", "boolean", "float", "double", "decimal",
    "string", "binary", "date", "timestamp", "to_date", "to_timestamp",
    "to_timestamp_ltz", "to_timestamp_ntz", "try_to_timestamp", "date_add", "date_sub",
    "date_diff", "datediff", "date_format", "date_trunc", "trunc", "last_day",
    "add_months", "year", "quarter", "month", "weekofyear", "day", "dayofmonth",
    "dayofweek", "dayofyear", "hour", "minute", "second", "unix_millis", "unix_micros",
    "timestamp_millis", "timestamp_micros", "length", "char_length", "octet_length",
    "upper", "lower", "ucase", "lcase", "trim", "ltrim", "rtrim", "lpad", "rpad",
    "substring", "substr", "substring_index", "concat", "concat_ws", "replace", "instr",
    "locate", "left", "right", "startswith", "endswith", "contains", "split",
    "regexp_extract", "regexp_replace", "translate", "reverse", "repeat", "ascii",
    "hex", "unhex", "md5", "sha1", "sha2", "crc32", "hash", "xxhash64",
    "array", "array_contains", "array_distinct", "array_join", "size", "cardinality",
    "element_at", "get", "slice", "struct", "named_struct", "explode", "posexplode")

  private val operators = Set("Project", "Filter", "Aggregate", "Expand", "Join", "Sort",
    "Distinct", "Union", "Except", "Intersect", "Generate", "Subquery", "SubqueryAlias",
    "WithCTE", "CTERelationDef", "CTERelationRef", "ResolvedHint", "Repartition",
    "RepartitionByExpression", "Range", "OneRowRelation", "View", "LogicalRelation",
    "DataSourceV2Relation")

  private val forbidden = Set("current_timestamp", "now", "current_date", "localtimestamp",
    "current_user", "session_user", "user", "current_database", "current_catalog",
    "current_timezone", "current_schema", "version", "reflect", "java_method",
    "input_file_name", "input_file_block_start", "input_file_block_length",
    "spark_partition_id", "monotonically_increasing_id", "uuid", "rand", "randn",
    "first", "last", "any_value", "collect_list", "collect_set", "min_by", "max_by")

  private val relativeDate =
    """(?i)['"]\s*(?:now|today|tomorrow|yesterday)(?:\s+[^'"]*)?\s*['"]""".r

  def checkText(query: String): Unit = {
    // Spark substitutes variables before parsing and resolves special typed
    // datetime literals during parsing, before a logical-plan check can see them.
    require(!query.contains("${"), "SQL variable substitution is not replayable")
    require(relativeDate.findFirstIn(query).isEmpty, "Use a fixed date or timestamp")
  }

  /** Spark 3.5.8 parseQuery accepts a query prefix. singleStatement (parsePlan)
    * enforces end-of-input but also accepts commands. Require both entry points
    * before resolving inputs, applying CTE substitution or creating a Dataset.
    */
  def parseRead(spark: SparkSession, sql: String): LogicalPlan = {
    checkText(sql)
    val parser = spark.sessionState.sqlParser
    parser.parsePlan(sql)
    CTESubstitution(parser.parseQuery(sql))
  }

  def checkParsed(plan: LogicalPlan, spark: SparkSession, inputs: Set[String]): Unit = {
    val state = spark.sessionState
    plan.collectWithSubqueries { case node =>
      node match {
        case r: UnresolvedRelation if r.multipartIdentifier.size == 1 =>
          val name = r.multipartIdentifier.head
          require(inputs(name) && state.catalog.getRawTempView(name).flatMap(_.plan).exists {
            case r: LogicalRelation => isParquet(r)
            case _ => false
          }, "Expected a registered Parquet snapshot")
        case f: UnresolvedTableValuedFunction =>
          val id = FunctionIdentifier("range")
          require(f.name.map(_.toLowerCase(Locale.ROOT)) == Seq("range") &&
            TableFunctionRegistry.builtin.lookupFunctionBuilder(id).exists { builtin =>
              state.tableFunctionRegistry.lookupFunctionBuilder(id).exists(_ eq builtin)
            }, "Only the built-in range table function is supported")
        case _ =>
      }
      node.expressions.foreach(_.foreach {
        case f: UnresolvedFunction =>
          val name = f.nameParts.last.toLowerCase(Locale.ROOT)
          val id = FunctionIdentifier(name)
          require(f.nameParts.size == 1 && functions(name) &&
            FunctionRegistry.builtin.lookupFunctionBuilder(id).exists { builtin =>
              state.functionRegistry.lookupFunctionBuilder(id).exists(_ eq builtin)
            }, "Unsupported or redefined function in recoverable SQL")
        case _ =>
      })
    }
  }

  def checkInputs(plan: LogicalPlan, allowed: Set[String]): Unit = {
    plan.collectWithSubqueries { case node =>
      node match {
        case _: Command | _: PlanWithUnresolvedIdentifier | _: RelationTimeTravel | _: UnresolvedWith =>
          throw new IllegalArgumentException("Only direct batch queries are supported")
        case r: DataSourceV2Relation =>
          require(IcebergSnapshots.isBound(r), "Unpinned catalog relation")
        case r: UnresolvedRelation =>
          require(r.multipartIdentifier.size == 1 && allowed(r.multipartIdentifier.head) &&
            !r.isStreaming && r.options.isEmpty, "Use registered immutable inputs or published steps")
        case f: UnresolvedTableValuedFunction =>
          require(f.name.map(_.toLowerCase(Locale.ROOT)) == Seq("range"),
            "Only range is supported as a table function")
        case r: LogicalRelation => require(isParquet(r), "Unpinned data source")
        case _ =>
          require(!Set("ScriptTransformation", "UnresolvedInlineTable", "LocalRelation",
            "UnresolvedIdentifier", "UnresolvedDataSource", "Sample", "Pivot",
            "GlobalLimit", "LocalLimit", "Offset", "Tail", "Window",
            "WithWindowDefinition")(node.getClass.getSimpleName), "Unsupported replay operator")
      }
      node.expressions.foreach(_.foreach {
        case f: UnresolvedFunction =>
          require(f.nameParts.size == 1 && functions(f.nameParts.head.toLowerCase(Locale.ROOT)),
            "Unsupported function in recoverable SQL")
        // FIRST, LAST and some ANSI functions already have concrete
        // expression nodes when the parser returns.
        case e if forbidden(e.prettyName.toLowerCase(Locale.ROOT)) ||
            e.isInstanceOf[org.apache.spark.sql.catalyst.expressions.WindowExpression] =>
          throw new IllegalArgumentException("Unsafe replay expression")
        case _ =>
      })
    }
  }

  private def isParquet(r: LogicalRelation): Boolean = r.relation match {
    case fs: HadoopFsRelation =>
      !r.isStreaming && r.catalogTable.isEmpty && fs.fileFormat.isInstanceOf[ParquetFileFormat] &&
        fs.location.isInstanceOf[InMemoryFileIndex] &&
        !fs.options.exists { case (k, v) =>
          Set("ignoremissingfiles", "ignorecorruptfiles")(k.toLowerCase(Locale.ROOT)) && v.toBoolean
        }
    case _ => false
  }

  private def floating(t: DataType): Boolean = t match {
    case FloatType | DoubleType => true
    case ArrayType(element, _) => floating(element)
    case s: StructType => s.fields.exists(f => floating(f.dataType))
    case _ => false
  }

  private def safeAggregate(a: AggregateFunction): Boolean = a.getClass.getSimpleName match {
    case "Count" | "CountIf" | "BitAndAgg" | "BitOrAgg" | "BitXorAgg" |
         "BoolAnd" | "BoolOr" | "Every" | "Some" => true
    // AVG of integral inputs uses a Double accumulator in Spark.
    case "Average" | "Sum" | "Min" | "Max" => !floating(a.dataType)
    case _ => false
  }

  def checkAnalyzed(plan: LogicalPlan): Unit = {
    require(plan.resolved && !plan.isStreaming, "Expected a resolved batch query")
    plan.collectWithSubqueries { case node =>
      require(operators(node.getClass.getSimpleName), s"Unsupported replay operator ${node.nodeName}")
      node match {
        case r: LogicalRelation => require(isParquet(r), "Unpinned file relation")
        case r: DataSourceV2Relation => require(IcebergSnapshots.isBound(r), "Unpinned catalog relation")
        case _ =>
      }
      node.expressions.foreach { e =>
        require(e.deterministic, "Pin volatile expressions to constants before replay")
        e.foreach { x =>
          require(x.getClass.getName.startsWith("org.apache.spark.sql.catalyst.expressions.") &&
            !x.isInstanceOf[UserDefinedExpression] && !forbidden(x.prettyName.toLowerCase(Locale.ROOT)),
            "Unsupported or volatile expression in recoverable SQL")
          x match {
            case a: AggregateFunction =>
              require(safeAggregate(a), "Order-sensitive or approximate aggregation is not replayable")
            case c: Cast if c.child.foldable && c.child.dataType == StringType &&
                Set[DataType](DateType, TimestampType, TimestampNTZType)(c.dataType) =>
              val text = Option(c.child.eval()).map(_.toString.trim.toLowerCase(Locale.ROOT))
              require(!text.exists(_.matches("(now|today|tomorrow|yesterday)(\\s+.*)?")),
                "Use a fixed date or timestamp")
            case _ =>
          }
        }
      }
    }
  }

  private def semanticSetting(key: String): Boolean =
    (key.startsWith("spark.sql.") && key != "spark.sql.warehouse.dir") || key.startsWith("spark.comet.") ||
      key.startsWith("spark.hadoop.") || key.startsWith("spark.iceberg.") ||
      key == "spark.plugins" || key == "spark.serializer" || key == "spark.shuffle.manager" ||
      key == "spark.default.parallelism"

  def settings(spark: SparkSession): String = {
    val conf = spark.sessionState.conf
    require(!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles,
      "Replay cannot skip missing or corrupt input files")
    // getAll already snapshots the entries. Re-read them on every attempt
    // without cloning all SparkConf settings into another mutable map first.
    val engine = spark.sparkContext.conf.getAll.filter(p => semanticSetting(p._1)).sorted
    val sql = conf.getAllConfs.iterator.filter(p => semanticSetting(p._1)).toVector.sorted
    Codec.digest((spark.version, org.apache.iceberg.IcebergBuild.fullVersion(), engine, sql,
      conf.sessionLocalTimeZone, conf.ansiEnabled, conf.caseSensitiveAnalysis,
      spark.sparkContext.hadoopConfiguration.get("fs.defaultFS", "file:///"),
      TimeZone.getDefault.getID, Locale.getDefault.toLanguageTag, System.getProperty("java.version")))
  }

  def parquet(fs: HadoopFsRelation): String =
    Codec.digest((fs.location.rootPaths.map(_.toString), fs.dataSchema.json,
      fs.partitionSchema.json, fs.fileFormat.getClass.getName, fs.options.toVector.sorted))

  def iceberg(table: SparkTable): String = {
    val read = table.table().properties().asScala.iterator.filter(_._1.startsWith("read.")).toVector.sorted
    Codec.digest((table.table().uuid().toString, table.snapshotId(), table.schema().json, read))
  }

  /** Stable occurrence numbers preserve attribute binding, including which
    * side of a self-join supplies a value. Raw ExprIds contain a JVM UUID and
    * an application-wide counter. Neither belongs in a cross-driver digest. */
  def identity(spark: SparkSession, query: String, plan: LogicalPlan, inputs: Set[String],
      options: Map[String, String], required: Boolean, settingsDigest: String): String = {
    val attributes = mutable.Map.empty[ExprId, Int]
    val files = new java.util.IdentityHashMap[HadoopFsRelation, String]()
    def slot(a: Attribute): Int = attributes.getOrElseUpdate(a.exprId, attributes.size)
    def source(node: LogicalPlan): String = node match {
      case relation: LogicalRelation =>
        val fs = relation.relation.asInstanceOf[HadoopFsRelation]
        // Use Spark's already cached listing. No new listing or data-page reads.
        files.computeIfAbsent(fs, _ => {
          val listed = fs.location.asInstanceOf[InMemoryFileIndex].allFiles()
            .map(f => (f.getPath.toString, f.getLen, f.getModificationTime)).sortBy(_._1)
          Codec.digest((parquet(fs), listed))
        })
      case r: DataSourceV2Relation => iceberg(r.table.asInstanceOf[SparkTable])
      case r: Range =>
        Codec.digest((r.start, r.end, r.step, r.numSlices.getOrElse(spark.leafNodeDefaultParallelism)))
      case _ => ""
    }
    def expression(e: Expression): String = {
      val detail = e match {
        case a: Attribute => slot(a).toString
        case l: Literal => l.sql
        case _ => ""
      }
      Codec.digest((e.getClass.getName, detail, e.children.map(expression)))
    }
    val nodes = plan.collectWithSubqueries { case node =>
      val output = node.output.map(a => (slot(a), a.name, a.dataType.json, a.nullable, a.metadata.json))
      (node.getClass.getName, node.children.size, output, node.expressions.map(expression), source(node))
    }
    Codec.digest(("replay-v1", query, settingsDigest, inputs.toVector.sorted,
      options.toVector.sorted, required, nodes))
  }
}
