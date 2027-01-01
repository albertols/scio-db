package com.db.myproject.mediation

import com.db.myproject.streaming.utils.dofn.ssl.SslConfig.SslConfigPath

package object configs {

  def absoluteURL(mediationConfig: MediationConfig) =
    mediationConfig.mediation.endpoint.fullUrl + mediationConfig.mediation.endpoint.domain

  /**
   * The same config pointing to another endpoint, e.g. a mock server in a test or in a local run.
   *
   * @param absoluteUrl
   *   scheme://host[:port]/path, the opposite of [[absoluteURL]]
   */
  def withEndpoint(mediationConfig: MediationConfig, absoluteUrl: String): MediationConfig = {
    val uri = new java.net.URI(absoluteUrl)
    require(uri.getScheme != null && uri.getHost != null, s"'$absoluteUrl' is not an absolute URL (scheme://host[:port]/path)")
    val hostAndPort = if (uri.getPort == -1) uri.getHost else s"${uri.getHost}:${uri.getPort}"
    val endpoint = mediationConfig.mediation.endpoint.copy(
      fullUrl = s"${uri.getScheme}://$hostAndPort",
      url = hostAndPort,
      domain = Option(uri.getRawPath).getOrElse("")
    )
    mediationConfig.copy(mediation = mediationConfig.mediation.copy(endpoint = endpoint))
  }

  case class MediationConfig(gcsBucket: String, gcp: Gcp, mediation: Mediation)

  case class Gcp(project: String, database: String)

  case class Mediation(
                        version: String,
                        configBlobPath: String,
                        pubsubAvro: String,
                        pubsubAvroAnalytics: String,
                        gcsHistoricalRelativePath: String,
                        retryNotifications: Boolean,
                        initialLoadBersDays: Int,
                        berWindow: String,
                        httpClientType: String,
                        ttlTime: Int,
                        akka: Option[Akka],
                        sslConfigPath: Option[SslConfigPath],
                        endpoint: Endpoint
  )

  case class Akka(
                   maxOpenRequests: Int,
                   maxOpenConnection: Int,
                   initialTimeout: Long,
                   completionTimeout: Long,
                   buffer: Int,
                   throttleRequests: Int,
                   throttlePerSecond: Int,
                   throttleBurst: Int
                 )

  case class Endpoint(
                       fullUrl: String,
                       url: String,
                       domain: String,
                       certEnabled: Boolean,
                       username: String,
                       password: String)

}
