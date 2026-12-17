package org.apache.spark.sql.ha

import scala.collection.JavaConverters._
import scala.collection.mutable
import io.fabric8.kubernetes.api.model.{OwnerReference, Pod}
import io.fabric8.kubernetes.client.{KubernetesClientBuilder, KubernetesClientException}

/** Failed Job Pods can live for days. Reclaim executors by immutable controller
  * UID even when no replacement is admitted and the scheduler never shut down. */
object ExecutorReaper {
  private[ha] val DriverUid = "batch-ha.spark.apache.org/driver-uid"
  private val App = "app.kubernetes.io/name"
  private val Component = "app.kubernetes.io/component"

  private def role(p: Pod, expected: String): Boolean =
    Option(p.getMetadata.getLabels).exists(labels =>
      labels.get(App) == "batch-ha" && labels.get(Component) == expected)

  private def controller(executor: Pod): Option[OwnerReference] = {
    val meta = executor.getMetadata
    if (!role(executor, "executor") || meta.getDeletionTimestamp != null) return None
    Option(meta.getOwnerReferences).filter(_.size == 1).map(_.get(0)).filter { ref =>
      ref.getKind == "Pod" && ref.getApiVersion == "v1" &&
        java.lang.Boolean.TRUE == ref.getController &&
        Option(ref.getName).exists(_.nonEmpty) && Option(ref.getUid).exists(_.nonEmpty) &&
        meta.getLabels.get(DriverUid) == ref.getUid
    }
  }

  private[ha] def orphan(executor: Pod, driver: Pod): Boolean =
    controller(executor).exists { ref =>
      val meta = driver.getMetadata
      role(driver, "driver") && meta.getName == ref.getName && meta.getUid == ref.getUid &&
        meta.getNamespace != null && meta.getNamespace == executor.getMetadata.getNamespace &&
        Option(driver.getStatus).exists(s => Set("Failed", "Succeeded").contains(s.getPhase))
    }

  def main(args: Array[String]): Unit = {
    val client = new KubernetesClientBuilder().build()
    try {
      val pods = client.pods().inNamespace(sys.env("POD_NAMESPACE"))
      val executors = pods.withLabel(App, "batch-ha").withLabel(Component, "executor")
      var cursor: String = null
      do {
        val page = executors.list(200, cursor)
        // Bound memory by the page size, even with a long Job TTL. A terminal
        // Pod cannot return to Running. A recreated name must still match UID.
        val owners = mutable.Map.empty[String, Option[Pod]]
        page.getItems.asScala.foreach { p =>
          controller(p).foreach { ref =>
            val driver = owners.getOrElseUpdate(ref.getName, Option(pods.withName(ref.getName).get()))
            if (driver.exists(orphan(p, _))) {
              val meta = p.getMetadata
              require(Option(meta.getResourceVersion).exists(_.nonEmpty))
              try {
                val deleted = pods.resource(p).lockResourceVersion(meta.getResourceVersion).delete()
                if (!deleted.isEmpty) println(s"HA REAP executor=${meta.getName} owner=${ref.getUid}")
              } catch {
                // Spark or the garbage collector raced this sweep. Re-evaluate
                // a changed Pod on the next pass, never retry a delete by name.
                case e: KubernetesClientException if e.getCode == 404 || e.getCode == 409 =>
                  println(s"HA REAP_SKIPPED executor=${meta.getName} status=${e.getCode}")
              }
            }
          }
        }
        cursor = page.getMetadata.getContinue
      } while (cursor != null && cursor.nonEmpty)
    } finally client.close()
  }
}
