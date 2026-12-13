package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.{HashMap, Map => JMap}

import org.apache.iceberg.rest.RESTClient
import org.apache.iceberg.rest.auth.{OAuth2Manager, OAuth2Util}

/** Iceberg instantiates this by class name. Keep the client secret in the OAuth
  * session only, out of SparkConf, the REST catalog properties and executor FileIO.
  */
final class IcebergPolarisAuth(name: String) extends OAuth2Manager(name) {
  private var credential: String = _
  private var endpoint: String = _

  override def initSession(client: RESTClient, properties: JMap[String, String]): OAuth2Util.AuthSession = {
    // Read only the original driver setting, never a file path supplied by /v1/config.
    val text = Files.readString(Paths.get(properties.get("credential-file"))).stripLineEnd
    require(text.matches("[^:\\s]+:[^\\s]+"), "Expected a single Polaris clientId:clientSecret")
    credential = text
    endpoint = properties.get("oauth2-server-uri")
    super.initSession(client, authenticated(properties))
  }

  override def catalogSession(client: RESTClient, properties: JMap[String, String]): OAuth2Util.AuthSession =
    super.catalogSession(client, authenticated(properties))

  private def authenticated(properties: JMap[String, String]): JMap[String, String] = {
    require(credential != null && endpoint != null && endpoint == properties.get("oauth2-server-uri"),
      "The REST catalog cannot change the configured OAuth endpoint")
    val copy = new HashMap[String, String](properties)
    copy.put("credential", credential)
    copy
  }
}
