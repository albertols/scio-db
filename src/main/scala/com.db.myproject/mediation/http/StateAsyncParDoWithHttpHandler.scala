package com.db.myproject.mediation.http

import com.db.myproject.mediation.MediationService.INITIAL_LOAD_PREFIX
import com.db.myproject.mediation.avro.MyEventRecordUtils.{getIdempotentNotificationKey, newEventRecordWithRetryIncrement}
import com.db.myproject.mediation.configs.MediationConfig
import com.db.myproject.mediation.http.StateAndTimerType.{InputBer, KVInputStringAndBer, KVOutputBerAndHttpResponse}
import com.db.myproject.mediation.http.clients.{AbstractHttpClient, HttpClientFactory}
import com.db.myproject.mediation.http.state.StateScalaAsyncDoFn
import com.db.myproject.mediation.notification.model.MyHttpResponse.{SENT_OR_DUPLICATED, koNotificationResponse}
import com.spotify.scio.transforms.DoFnWithResource.ResourceType
import org.apache.beam.sdk.state.{BagState, Timer}
import org.apache.beam.sdk.transforms.DoFn
import org.apache.beam.sdk.values.KV
import org.joda.time.Duration
import org.slf4j.{Logger, LoggerFactory}
import zio.Runtime

import scala.collection.JavaConverters._
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/**
 * @param mediationConfig
 *   travels with the DoFn, so every worker sees the config that was resolved when the pipeline was built
 * @param applyInitialLoad,
 *   interim flag for testing
 * @param httpClientFactory
 *   builds the HTTP client on each worker. Tests pass a factory that returns a fake client
 * @param retryPolicy
 *   only used when `mediation.retry-notifications` is enabled
 */
class StateAsyncParDoWithHttpHandler(
  mediationConfig: MediationConfig,
  applyInitialLoad: Boolean,
  httpClientFactory: HttpClientFactory,
  retryPolicy: RetryPolicy
) extends StateScalaAsyncDoFn[
      StateAndTimerType.KVInputStringAndBer,
      StateAndTimerType.KVOutputBerAndHttpResponse,
      AbstractHttpClient
    ] {

  /** HTTP client chosen by `mediation.http-client-type`. */
  def this(mediationConfig: MediationConfig, applyInitialLoad: Boolean) =
    this(mediationConfig, applyInitialLoad, HttpClientFactory.fromConfig(mediationConfig), RetryPolicy.DEFAULT)

  def this(mediationConfig: MediationConfig, applyInitialLoad: Boolean, httpClientFactory: HttpClientFactory) =
    this(mediationConfig, applyInitialLoad, httpClientFactory, RetryPolicy.DEFAULT)

  @transient lazy val log: Logger = LoggerFactory getLogger getClass.getName
  private val BUFFER_TIME = Duration.standardSeconds(mediationConfig.mediation.ttlTime)
  @transient implicit lazy val zioRuntime: Runtime[Any] = Runtime.default

  override def createResource(): AbstractHttpClient = httpClientFactory.create(mediationConfig)

  // one client per handler: all the clones of this DoFn in a JVM share it, and two handlers (e.g. two tests) never do
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE

  override def processElement(
    input: StateAndTimerType.KVInputStringAndBer
  ): StateAndTimerType.FutureKVOutputBerAndHttpResponse =
    // STEP 4.2)
    Try(mediationConfig.mediation.retryNotifications match {
      case true  => sendPushWithRetryZio(input.getValue)
      case false => getResource.sendPushWithFutureResponse(input.getValue)
    }) match {
      case Success(s) =>
        // the request left and failed afterwards (timeout, connection reset, HTTP 500...): a KO for whoever reads the output,
        // not just an error in the logs of the worker
        s.recover { case NonFatal(ex) =>
          log.error(s"[ko_notification=${input.getKey}] HTTP request failed", ex)
          KV.of(input.getValue, koNotificationResponse(s"NOTIFICATION_ERROR: ${ex}"))
        }(StateScalaAsyncDoFn.sameThreadExecutionContext)
      case Failure(ex) =>
        Future.successful(KV.of(input.getValue, koNotificationResponse(s"NOTIFICATION_ERROR: ${ex}")))
    }

  def sendPushWithRetryZio(
    record: InputBer
  )(implicit zioRuntime: Runtime[Any]): StateAndTimerType.FutureKVOutputBerAndHttpResponse = {
    import zio._
    lazy val futureRetriableBer = ZIO
      .attempt {
        getResource.sendPushWithFutureResponse(newEventRecordWithRetryIncrement(record))
      }
      .retry(Schedule.fixed(zio.Duration.fromScala(retryPolicy.backoff)) && Schedule.recurs(retryPolicy.maxRetries))
      .onError(cause =>
        ZIO.succeed(
          log.error(s"[exhausted_notification=${record.getEvent.getTransactionId}] Retried error:${cause}", cause)
        )
      )

    Unsafe.unsafe { implicit unsafe =>
      zioRuntime.unsafe.run(futureRetriableBer).getOrThrowFiberFailure()
    }
  }

  override protected def settingElementTTLTimer(
    buffer: BagState[StateAndTimerType.KVInputStringAndBer],
    ttl: Timer,
    input: KVInputStringAndBer
  ): Unit = {
    if (buffer.read.asScala.size == 0) {
      ttl.offset(BUFFER_TIME).setRelative()
      // log.info(s"[settingElementTTLTimer] TTL=${ttl.getCurrentRelativeTime} for key=${getIdempotentBerKey(input.getValue)}")
    }
  }

  override protected def addIdempotentElementInBuffer(
    buffer: BagState[KVInputStringAndBer],
    input: KVInputStringAndBer
  ): Unit = {
    buffer.add(input)
    log.info(s"buffer_size=${buffer.read.asScala.size}, new buffer entry ${input.getKey}")
  }

  override protected def alreadySentOrLoaded(
    buffer: BagState[StateAndTimerType.KVInputStringAndBer],
    element: StateAndTimerType.KVInputStringAndBer,
    ttl: Timer
  ): Boolean = {
    val newKey = element.getKey
    if (isInitialLoad(element.getValue)) {
      log.info(s"[alreadySentOrLoaded] already $newKey, as Event.getId=${element.getValue.getEvent.getId}")
      true
    } else {
      log.info(s"[alreadySentOrLoaded] Checking idempotent newKey=$newKey")
      val res = buffer.read.asScala.find { kvBer =>
        val storedBerKey = getIdempotentNotificationKey(kvBer.getValue)
        log.info(s"\t\tstoredBerKey=$storedBerKey")
        storedBerKey.equals(newKey)
      }.size
      res > 0 match {
        case true =>
          log.info(s"duplicated key=$newKey")
          true
        case false =>
          log.info(s"processing key=$newKey")
          setTTL(ttl, newKey)
          false
      }
    }
  }

  override protected def initialLoad(
    buffer: BagState[StateAndTimerType.KVInputStringAndBer],
    element: StateAndTimerType.KVInputStringAndBer,
    ttl: Timer
  ) = {
    val record = element.getValue
    if (isInitialLoad(record)) {
      val newKey = getIdempotentNotificationKey(record)
      log.info(s"[initialLoad] saving with key=$newKey")
      buffer.add(KV.of(newKey, record))
      setTTL(ttl, newKey)
    }
  }

  /** "historical" notifications are told by their Event.id, which a notification is not obliged to have (it is not part of the key). */
  private def isInitialLoad(record: InputBer): Boolean =
    applyInitialLoad && Option(record.getEvent.getId).exists(_.toString.startsWith(s"${INITIAL_LOAD_PREFIX}_"))

  /**
   * The TTL is relative to the processing time of the runner, never to the wall clock of the worker: it is the same thing on Dataflow,
   * and it is what lets a `TestStream` fire the timer with `advanceProcessingTime`.
   */
  private def setTTL(ttl: Timer, key: String): Unit = {
    log.info(s"[setTTL] new_ttl_key=$key, ttl_free=${ttl.getCurrentRelativeTime.plus(BUFFER_TIME)}")
    ttl.offset(BUFFER_TIME).setRelative()
  }

  override protected def outputAlreadySentOrLoaded(
    element: KVInputStringAndBer,
    out: DoFn.OutputReceiver[KVOutputBerAndHttpResponse]
  ): Unit =
    out.output(
      KV.of(
        element.getValue,
        SENT_OR_DUPLICATED
      )
    )
}

/**
 * @param maxRetries
 *   extra attempts after the first one
 * @param backoff
 *   fixed pause between two attempts
 */
final case class RetryPolicy(maxRetries: Int = 3, backoff: FiniteDuration = 10.seconds)

object RetryPolicy {
  val DEFAULT: RetryPolicy = RetryPolicy()
}
