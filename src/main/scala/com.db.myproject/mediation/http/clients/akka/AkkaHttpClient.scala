package com.db.myproject.mediation.http.clients.akka

import akka.actor.ActorSystem
import akka.http.scaladsl.Http
import akka.http.scaladsl.model._
import akka.http.scaladsl.settings.ConnectionPoolSettings
import akka.http.scaladsl.unmarshalling.Unmarshal
import akka.stream.scaladsl.{Flow, Sink, Source}
import akka.stream.{OverflowStrategy, ThrottleMode}
import akka.util.ByteString
import com.db.myproject.mediation.MediationService.MySslConfig
import com.db.myproject.mediation.avro.MyEventRecordUtils.newBerWithLastNHubTimestamp
import com.db.myproject.mediation.configs.{absoluteURL, MediationConfig}
import com.db.myproject.mediation.http.StateAndTimerType.{FutureKVOutputBerAndHttpResponse, InputBer, OutputBer}
import com.db.myproject.mediation.http.clients.{AbstractHttpClient, HttpClientFactory}
import com.db.myproject.mediation.notification.NotificationFactory.getRequest
import com.db.myproject.mediation.notification.model.MyHttpRequest
import com.db.myproject.mediation.notification.model.MyHttpResponse.NotificationResponse
import com.db.myproject.utils.time.TimeUtils.jodaNowGetMillis
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.beam.sdk.values.KV
import org.slf4j.{Logger, LoggerFactory}

import java.util.concurrent.TimeUnit
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/**
 * Akka HTTP client. Everything it needs comes from the [[MediationConfig]] it is built with (there is no global state), so the same
 * JVM can hold several clients pointing to different endpoints: the real one, a local mock server in a test...
 *
 * It owns its `ActorSystem`, released by [[close]].
 */
class AkkaHttpClient(mediationConfig: MediationConfig) extends AbstractHttpClient {

  import AkkaHttpClient._
  import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._

  private val akkaConfig = mediationConfig.mediation.akka.getOrElse(
    throw new IllegalArgumentException("'mediation.akka' config is mandatory when mediation.http-client-type=akka")
  )
  private val endpoint = mediationConfig.mediation.endpoint
  private val targetUrl = absoluteURL(mediationConfig)
  // host, port and scheme come from full-url, so that endpoints such as http://localhost:8080 can be reached
  private val endpointUri = Uri(endpoint.fullUrl)
  private val host = endpointUri.authority.host.address()
  private val port = endpointUri.effectivePort

  implicit private val system: ActorSystem = ActorSystem(ACTOR_SYSTEM_NAME, actorSystemConfig, getClass.getClassLoader)
  implicit private val ec: ExecutionContext = system.dispatcher

  private val connectionPoolSettings = ConnectionPoolSettings(system)
    .withMaxOpenRequests(akkaConfig.maxOpenRequests)
    .withMaxConnections(akkaConfig.maxOpenConnection)

  private val poolClient: Flow[(HttpRequest, Any), (Try[HttpResponse], Any), Any] =
    if (endpointUri.scheme == "https") {
      if (endpoint.certEnabled) {
        val sslConfigPath = mediationConfig.mediation.sslConfigPath.getOrElse(
          throw new IllegalArgumentException("'mediation.ssl-config-path' is mandatory when endpoint.cert-enabled=true")
        )
        val sslConfig = MySslConfig(sslConfigPath, mediationConfig.gcp.project).sslConfig
        Http().cachedHostConnectionPoolHttps(
          host,
          port,
          connectionContext = AkkaSSLContextFromSecretManager.httpsConnectionContext(sslConfig),
          settings = connectionPoolSettings
        )
      } else Http().cachedHostConnectionPoolHttps(host, port, settings = connectionPoolSettings)
    } else Http().cachedHostConnectionPool(host, port, settings = connectionPoolSettings)

  private val poolClientFlow = poolClient
    .initialTimeout(FiniteDuration(akkaConfig.initialTimeout, TimeUnit.SECONDS))
    .completionTimeout(FiniteDuration(akkaConfig.completionTimeout, TimeUnit.SECONDS))
    .buffer(akkaConfig.buffer, OverflowStrategy.backpressure)
    .throttle(akkaConfig.throttleRequests, akkaConfig.throttlePerSecond.second, akkaConfig.throttleBurst, ThrottleMode.Shaping)

  log.info(s"AkkaHttpClient ready, target=$targetUrl (host=$host, port=$port, certEnabled=${endpoint.certEnabled})")

  override def sendPushWithFutureResponse(ber: OutputBer): FutureKVOutputBerAndHttpResponse = {
    val beforeNhubTs = jodaNowGetMillis
    sendPush(ber)
      .flatMap {
        case (Success(response), _) if response.status.isSuccess() =>
          log.info(s"Unmarshalling $response")
          Unmarshal(response.entity).to[NotificationResponse]
        case (Success(response), _) =>
          // the entity must always be consumed, otherwise its connection never goes back to the pool
          response.discardEntityBytes()
          Future.failed(new Exception(s"NHUB Request failed with HTTP status: ${response.status}"))
        case (Failure(ex), _) =>
          Future.failed(new Exception(s"NHUB Request failed with exception: $ex", ex))
      }
      .map(k => KV.of(newBerWithLastNHubTimestamp(ber, beforeNhubTs), k))
  }

  def sendPush(record: InputBer): Future[(Try[HttpResponse], Any)] =
    getResponseFuture(
      getRequest(record)
        .asInstanceOf[MyHttpRequest.HttpRequest]
        .toJson
        .toString,
      targetUrl
    )

  def getResponseFuture(reqRawString: String, url: String): Future[(Try[HttpResponse], Any)] = {
    log.info(s"reqRawString=$reqRawString")
    val entity = HttpEntity(MediaTypes.`application/json`, ByteString(reqRawString))
    val httpRequest = HttpRequest(
      method = HttpMethods.POST,
      uri = url,
      entity = entity
    )
    log.debug(s"httpRequest=${httpRequest}")
    Source
      .single(httpRequest -> ())
      .via(poolClientFlow)
      .runWith(Sink.head)
  }

  override def close(): Unit = {
    log.info(s"Closing AkkaHttpClient, target=$targetUrl")
    try Await.ready(Http().shutdownAllConnectionPools().flatMap(_ => system.terminate()), CLOSE_TIMEOUT)
    catch { case NonFatal(e) => log.warn(s"AkkaHttpClient for $targetUrl was not closed cleanly", e) }
  }
}

object AkkaHttpClient extends HttpClientFactory {
  private val log: Logger = LoggerFactory.getLogger(getClass.getName)
  private val ACTOR_SYSTEM_NAME = "mediation-akka-http"
  private val CLOSE_TIMEOUT = 30.seconds

  /** Daemon threads: an idle client must never keep a finished (local) pipeline alive. */
  private def actorSystemConfig: Config =
    ConfigFactory.parseString("akka.daemonic = on").withFallback(ConfigFactory.load(getClass.getClassLoader))

  override def create(mediationConfig: MediationConfig): AbstractHttpClient = new AkkaHttpClient(mediationConfig)
}
