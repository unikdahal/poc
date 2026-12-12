package org.apache.spark.sql.lc

import java.util.WeakHashMap

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.types._

/** The session owner installs a snapshot after authenticating the tenant. Never read SQLConf here. */
final case class Registration(image: String, output: StructType, summary: Boolean = false) {
  require(image.matches("sha256:[0-9a-f]{64}"), "Use an immutable Docker image ID")
  require(output.nonEmpty && output.length <= 64)
  require(output.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT)).distinct.length == output.length)
  output.foreach { f =>
    require(f.name.matches("[a-zA-Z_][a-zA-Z_0-9]{0,127}"))
    require(Registry.supported(f.dataType), s"Unsupported output type: ${f.dataType}")
  }
}

private[lc] final case class Binding(tenant: String, name: String, spec: Registration)

object Registry {
  private val sessions = new WeakHashMap[SparkSession, Map[String, Binding]]

  def install(session: SparkSession, tenant: String, functions: Map[String, Registration]): Unit =
    sessions.synchronized {
      require(tenant.matches("[A-Za-z0-9_.-]{1,96}"), "Use a bounded, opaque tenant ID")
      require(!sessions.containsKey(session), "Use a fresh session for each tenant")
      sessions.put(session, functions.map { case (name, spec) =>
        require(name.matches("[A-Za-z_][A-Za-z_0-9]{0,127}\\.[A-Za-z_][A-Za-z_0-9]{0,127}"))
        name -> Binding(tenant, name, spec.copy(output = StructType(spec.output.fields.clone())))
      })
    }

  private[lc] def resolve(session: SparkSession, name: String): Binding = sessions.synchronized {
    Option(sessions.get(session)).flatMap(_.get(name))
      .getOrElse(fail(s"Unregistered function $name"))
  }

  private[lc] def supported(dt: DataType): Boolean = dt match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
         StringType | BinaryType | DateType | TimestampType | TimestampNTZType => true
    case d: DecimalType => d.scale >= 0
    case _ => false
  }

  private[lc] def fail(reason: String): Nothing =
    throw new AnalysisException(s"lc_python_runner: $reason")
}
