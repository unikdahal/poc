package org.apache.spark.sql.ha

import java.lang.reflect.Modifier
import java.net.URI
import scala.util.Try

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

/** Validate the destination before starting a driver or collecting a retired run.
  * Do not instantiate credential providers or contact the bucket during admission.
  */
private[ha] object S3 {
  def output(conf: org.apache.spark.SparkConf, root: String): Unit = {
    val bucket = validateRoot(root)
    conf.set("spark.sql.sources.commitProtocolClass",
      "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
      .set("spark.sql.parquet.output.committer.class",
        "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter")
      .set("spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a",
        "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory")
    Seq("committer.name" -> "magic", "committer.magic.enabled" -> "true",
      "committer.abort.pending.uploads" -> "false").foreach { case (key, value) =>
      conf.set("spark.hadoop.fs.s3a." + key, value)
      conf.set(s"spark.hadoop.fs.s3a.bucket.$bucket.$key", value)
    }
  }

  def validateRoot(value: String): String = {
    val uri = Try(new URI(value)).getOrElse(throw new IllegalArgumentException("Invalid S3A root"))
    val bucket = uri.getHost
    require(uri.getScheme == "s3a" && bucket != null && bucket == uri.getRawAuthority &&
      bucket.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]") &&
      !bucket.matches("[0-9]+(\\.[0-9]+){3}"), "Use s3a://bucket/prefix with a DNS bucket name")
    val parts = uri.getRawPath.stripPrefix("/").stripSuffix("/").split("/", -1)
    require(uri.getRawQuery == null && uri.getRawFragment == null &&
      parts.forall(p => p.matches("[A-Za-z0-9._+=-]+") && p != "." && p != ".."),
      "Use a dedicated S3A prefix without empty, escaped, relative or glob components")
    bucket
  }

  def validate(root: String, options: Map[String, String], production: Boolean): Unit = {
    if (new Path(root).toUri.getScheme != "s3a") return
    val bucket = validateRoot(root)
    val conf = new Configuration()
    val secrets = Seq(".access.key", ".secret.key", ".session.token", ".proxy.password",
      ".server-side-encryption.key", ".encryption.key")
    options.foreach { case (key, value) =>
      require(!key.startsWith("fs.s3a."), "Use spark.hadoop.fs.s3a.* for S3A options")
      if (key.startsWith("spark.hadoop.")) {
        require(!key.startsWith("spark.hadoop.fs.s3a.") || !secrets.exists(key.endsWith),
          "Keep S3A secrets outside job properties. Use a credential provider.")
        conf.set(key.stripPrefix("spark.hadoop."), value)
      }
    }
    // Bucket-specific overrides take priority over global S3A options.
    def setting(key: String): Option[String] =
      Option(conf.getTrimmed(s"fs.s3a.bucket.$bucket.$key")).orElse(Option(conf.getTrimmed(s"fs.s3a.$key")))
    def flag(key: String, default: Boolean): Boolean = setting(key) match {
      case None => default
      case Some(value) if value.equalsIgnoreCase("true") => true
      case Some(value) if value.equalsIgnoreCase("false") => false
      case _ => throw new IllegalArgumentException(s"Expected a boolean for spark.hadoop.fs.s3a.$key")
    }

    val tls = flag("connection.ssl.enabled", default = true)
    require(!production || tls, "Production S3A checkpoints require HTTPS")
    flag("path.style.access", default = false)
    require(!flag("multipart.purge", default = false), "Bucket-wide multipart purging is unsafe")
    val protocol = if (tls) "https" else "http"
    setting("endpoint").foreach { value =>
      val url = if (value.contains("://")) value else s"$protocol://$value"
      val uri = Try(new URI(url)).getOrElse(throw new IllegalArgumentException("Invalid S3A endpoint"))
      require(uri.getScheme == protocol && uri.getHost != null && uri.getUserInfo == null &&
        uri.getRawPath.isEmpty && uri.getQuery == null && uri.getFragment == null &&
        !value.endsWith(":") && (uri.getPort == -1 || (uri.getPort > 0 && uri.getPort <= 65535)),
        "Use a host and optional port matching the S3A TLS setting, without credentials or a path")
    }
    setting("endpoint.region").foreach { region =>
      require(region.matches("[A-Za-z0-9][A-Za-z0-9-]*"), "Invalid S3A signing region")
    }

    val providers = setting("aws.credentials.provider").getOrElse("")
    val loader = conf.getClassLoader
    val api = Class.forName("com.amazonaws.auth.AWSCredentialsProvider", false, loader)
    providers.split(",", -1).foreach { provider =>
      val cls = Try(Class.forName(provider.trim, false, loader)).getOrElse(
        throw new IllegalArgumentException("Missing S3A credential provider class"))
      require(api.isAssignableFrom(cls) && !Modifier.isAbstract(cls.getModifiers) &&
        cls.getName != "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
        "Configure an authenticated S3A provider implementing the AWS SDK v1 interface")
    }
  }
}
