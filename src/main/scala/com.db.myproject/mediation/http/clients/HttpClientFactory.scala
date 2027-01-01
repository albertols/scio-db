package com.db.myproject.mediation.http.clients

import com.db.myproject.mediation.configs.MediationConfig
import com.db.myproject.mediation.http.clients.akka.AkkaHttpClient
import com.db.myproject.mediation.http.clients.zio.ZioHttpClient

/**
 * Serializable recipe for an [[AbstractHttpClient]].
 *
 * HTTP clients hold connection pools, threads or actor systems, so they cannot travel inside a DoFn. The DoFn ships this factory
 * instead and every worker builds its own client from it. It is also the seam for testing: pass a factory that returns a fake client
 * and no socket is opened.
 */
trait HttpClientFactory extends Serializable {
  def create(mediationConfig: MediationConfig): AbstractHttpClient
}

object HttpClientFactory {
  val AKKA = "akka"
  val ZIO = "zio"

  /** Factory selected by `mediation.http-client-type`. */
  def fromConfig(mediationConfig: MediationConfig): HttpClientFactory =
    mediationConfig.mediation.httpClientType match {
      case AKKA => AkkaHttpClient
      case ZIO  => ZioHttpClient
      case other =>
        throw new IllegalArgumentException(
          s"Unknown mediation.http-client-type='$other'. " +
            s"Use '$AKKA', '$ZIO' or pass your own HttpClientFactory to StateAsyncParDoWithHttpHandler"
        )
    }
}
