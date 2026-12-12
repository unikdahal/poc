package org.apache.spark.sql.ha

import java.io.File
import java.nio.file.{Files, Paths}
import java.security.MessageDigest

private[ha] object Distribution {
  lazy val identity: String = {
    require(Runtime.version().feature() == 17, "Use the same JDK 17 release on each supervisor")
    val buffer = new Array[Byte](128 * 1024)
    val artifacts = sys.props("java.class.path").split(File.pathSeparator).map { entry =>
      val path = Paths.get(entry)
      require(Files.isRegularFile(path), s"Expected a packaged jar at $path")
      val sha = MessageDigest.getInstance("SHA-256")
      val in = Files.newInputStream(path)
      try {
        var n = in.read(buffer)
        while (n >= 0) {
          sha.update(buffer, 0, n)
          n = in.read(buffer)
        }
      } finally in.close()
      (path.getFileName.toString, sha.digest().map("%02x".format(_)).mkString)
    }
    Digest(Codec.encode((sys.props("java.runtime.version"), artifacts)))
  }
}
