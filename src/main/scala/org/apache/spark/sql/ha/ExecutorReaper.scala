package org.apache.spark.sql.ha

import scala.collection.JavaConverters._
import io.fabric8.kubernetes.api.model.Pod
import io.fabric8.kubernetes.client.KubernetesClientBuilder

/** Failed Job Pods can live for days. Reclaim executors by immutable controller
  * UID even when no replacement is admitted and the scheduler never shut down. */
object ExecutorReaper {
  private val component = "app.kubernetes.io/component"
  private[ha] def orphan(executor: Pod, drivers: Map[String, Pod]): Boolean = {
    val refs = executor.getMetadata.getOwnerReferences.asScala
    refs.size == 1 && refs.exists { ref =>
      ref.getKind == "Pod" && ref.getApiVersion == "v1" &&
        drivers.get(ref.getUid).exists { driver =>
          driver.getMetadata.getName == ref.getName &&
            driver.getMetadata.getLabels.get(component) == "driver" &&
            Set("Failed", "Succeeded").contains(driver.getStatus.getPhase)
        }
    }
  }

  def main(args: Array[String]): Unit = {
    val client = new KubernetesClientBuilder().build()
    try {
      val pods = client.pods().inNamespace(sys.env("POD_NAMESPACE"))
      val all = pods.withLabel("app.kubernetes.io/name", "batch-ha")
        .list().getItems.asScala.toVector
      val drivers = all.filter(_.getMetadata.getLabels.get(component) == "driver")
        .map(p => p.getMetadata.getUid -> p).toMap
      all.filter(p => p.getMetadata.getLabels.get(component) == "executor" &&
        p.getMetadata.getDeletionTimestamp == null && orphan(p, drivers)).foreach { p =>
        pods.resource(p).lockResourceVersion(p.getMetadata.getResourceVersion).delete()
        println(s"HA REAP executor=${p.getMetadata.getName}")
      }
    } finally client.close()
  }
}
