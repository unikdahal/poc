package org.apache.iceberg.spark.source

import org.apache.iceberg.{FileScanTask, ScanTask, ScanTaskParser}
import org.apache.spark.sql.connector.read.InputPartition
import scala.collection.JavaConverters._

/** SparkInputPartition is package-private in Iceberg. Use Iceberg's own scan
  * task encoding, including split, residual, partition spec and delete files. */
object RecoveryScanTasks {
  def files(input: InputPartition): Option[Vector[String]] = input match {
    case p: SparkInputPartition if p.allTasksOfType(classOf[FileScanTask]) =>
      val tasks = p.taskGroup[ScanTask]().tasks().asScala
      if (tasks.isEmpty) None
      else Some(tasks.iterator.map(t => ScanTaskParser.toJson(t.asFileScanTask())).toVector)
    case _ => None
  }
}
