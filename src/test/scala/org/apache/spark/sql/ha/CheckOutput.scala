package org.apache.spark.sql.ha

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.GroupReadSupport

/** Independent Parquet reader. No Spark aggregation or shuffle code is shared with the run. */
object CheckOutput {
  def main(args: Array[String]): Unit = {
    val path = new Path(args(0))
    val count = args.lift(1).getOrElse("200000").toLong
    val conf = new Configuration()
    val files = path.getFileSystem(conf).listStatus(path).filter(_.getPath.getName.endsWith(".parquet"))
    val seen = scala.collection.mutable.Set.empty[Long]
    files.foreach { file =>
      val input = ParquetReader.builder(new GroupReadSupport(), file.getPath).withConf(conf).build()
      try {
        Iterator.continually(input.read()).takeWhile(_ != null).foreach { row =>
          val k = row.getLong("k", 0)
          require(k >= 0 && k < 7 && seen.add(k), s"Invalid or duplicate key $k")
          val ids = k until count by 7L
          require(row.getLong("n", 0) == ids.length, s"Wrong count for $k")
          require(row.getLong("total", 0) == ids.sum, s"Wrong sum for $k")
        }
      } finally input.close()
    }
    require(seen.size == 7, s"Missing keys, saw $seen")
    println(s"Verified all counts and sums for $count source rows")
  }
}
