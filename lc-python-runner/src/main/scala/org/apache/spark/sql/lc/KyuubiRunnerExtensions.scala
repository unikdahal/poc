package org.apache.spark.sql.lc

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.security.{KeyFactory, PublicKey, Signature}
import java.security.spec.X509EncodedKeySpec
import java.util.Base64

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

/** Use instead of RunnerExtensions on a Kyuubi shared driver. No SQLConf fallback. */
final class KyuubiRunnerExtensions extends RunnerExtensions {
  private val snapshot = KyuubiRegistry.load(sys.env.getOrElse("LC_KYUUBI_REGISTRY",
    "/etc/lc/registry.json"))

  override private[lc] def resolve(session: SparkSession, name: String): Binding =
    snapshot.resolve(session, name)
}

private[lc] final class KyuubiRegistry(keys: Map[String, PublicKey],
    users: Map[String, String], functions: Map[String, Map[String, Binding]]) {

  def resolve(session: SparkSession, name: String): Binding = {
    // Kyuubi's SparkOperation installs these properties for the current statement.
    // An operation-supplied public key alone does not establish trust.
    val sc = session.sparkContext
    val principal = sc.getLocalProperty("kyuubi.session.user")
    val key = sc.getLocalProperty("kyuubi.session.sign.publickey")
    val signed = sc.getLocalProperty("kyuubi.session.user.sign")
    val verified = try {
      principal != null && principal.length <= 512 && signed != null && signed.length <= 512 &&
        key != null && key.length <= 512 && keys.get(key).exists { pinned =>
          val verifier = Signature.getInstance("SHA256withECDSA")
          verifier.initVerify(pinned)
          verifier.update(principal.getBytes(UTF_8))
          verifier.verify(Base64.getDecoder.decode(signed))
        }
    } catch { case NonFatal(_) => false }
    if (!verified) Registry.fail("Missing or invalid signed Kyuubi identity")
    users.get(principal).flatMap(functions.get).flatMap(_.get(name))
      .getOrElse(Registry.fail("Function is not registered for this identity"))
  }
}

private[lc] object KyuubiRegistry {
  def load(file: String): KyuubiRegistry = {
    val path = Paths.get(file)
    require(path.isAbsolute && Files.isRegularFile(path), "Use an absolute driver registry file")
    val input = Files.newInputStream(path)
    val bytes = try input.readNBytes(4194305) finally input.close()
    require(bytes.length <= 4194304, "Registry is larger than 4 MiB")
    val root = new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes)

    def entries(node: JsonNode): Map[String, JsonNode] = {
      require(node != null && node.isObject && node.size() > 0, "Expected registry object")
      node.fields().asScala.map(e => e.getKey -> e.getValue).toMap
    }
    def value(node: JsonNode): String = {
      require(node != null && node.isTextual && node.textValue().nonEmpty, "Expected registry string")
      node.textValue()
    }
    val config = entries(root)
    require(config.keySet == Set("publicKeys", "users", "tenants"), "Unknown or missing registry keys")
    require(config("publicKeys").isArray && config("publicKeys").size() > 0, "Pin a Kyuubi key")
    val keys = config("publicKeys").elements().asScala.map { k =>
      val encoded = value(k)
      val key = KeyFactory.getInstance("EC").generatePublic(
        new X509EncodedKeySpec(Base64.getDecoder.decode(encoded)))
      encoded -> key
    }.toMap
    val tenants = entries(config("tenants")).map { case (tenant, definitions) =>
      require(tenant.matches("[A-Za-z0-9_.-]{1,96}"), "Invalid tenant ID")
      tenant -> entries(definitions).map { case (name, node) =>
        require(name.matches("[A-Za-z_][A-Za-z_0-9]{0,127}\\.[A-Za-z_][A-Za-z_0-9]{0,127}"))
        val spec = entries(node)
        require(spec.keySet == Set("image", "output", "mode"), "Unknown or missing function keys")
        val mode = value(spec("mode"))
        require(mode == "rows" || mode == "summary", "Invalid function mode")
        val registration = Registration(value(spec("image")), StructType.fromDDL(value(spec("output"))),
          summary = mode == "summary")
        name -> Binding(tenant, name, registration)
      }
    }
    val users = entries(config("users")).map { case (user, tenant) =>
      require(user.nonEmpty && user.length <= 512 && tenants.contains(value(tenant)), "Invalid user binding")
      user -> value(tenant)
    }
    new KyuubiRegistry(keys, users, tenants)
  }
}
