package mediation.support

import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.getIdempotentNotificationKey
import com.db.myproject.mediation.configs.MediationConfig
import com.db.myproject.mediation.http.StateAndTimerType.{FutureKVOutputBerAndHttpResponse, KVOutputBerAndHttpResponse, OutputBer}
import com.db.myproject.mediation.http.clients.{AbstractHttpClient, HttpClientFactory}
import com.db.myproject.mediation.notification.model.MyHttpResponse.NotificationResponse
import org.apache.beam.sdk.values.KV

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, Executors, ThreadFactory, TimeUnit}
import scala.collection.JavaConverters._
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success, Try}

/** What the [[FakeHttpClient]] answers to one request. */
sealed trait FakeReply

object FakeReply {

  /** The Future completes with an HTTP response after `delay`. With no delay the Future is already completed when it is returned. */
  final case class Ok(delay: FiniteDuration = Duration.Zero) extends FakeReply

  /** The Future fails after `delay`: timeout, connection reset, HTTP 500... */
  final case class AsyncFailure(delay: FiniteDuration = Duration.Zero, message: String = "async boom") extends FakeReply

  /** No Future at all: the client throws while building the request. */
  final case class SyncFailure(message: String = "sync boom") extends FakeReply
}

/**
 * Script and memory of a [[FakeHttpClient]].
 *
 * Beam serializes the DoFn, and with it the [[HttpClientFactory]], so the client that ends up sending the requests is never the object
 * created by the test. Both sides meet here instead: a JVM-wide registry, which is fine as the DirectRunner lives in the JVM of the
 * test.
 *
 * {{{
 *   val http = FakeHttpScenario.create().reply("tx-1", FakeReply.AsyncFailure()).defaultReply(FakeReply.Ok(50.millis))
 *   new StateAsyncParDoWithHttpHandler(config, applyInitialLoad = false, http.factory)
 *   // run the pipeline...
 *   http.requestedKeys shouldBe Seq("tx-1")
 * }}}
 */
final class FakeHttpScenario private (val id: String) {
  private val script = new ConcurrentHashMap[String, List[FakeReply]]()
  @volatile private var fallback: FakeReply = FakeReply.Ok()
  private val received = new ConcurrentLinkedQueue[MyEventRecord]()
  val clientsCreated = new AtomicInteger(0)
  val clientsClosed = new AtomicInteger(0)

  /** Replies for an idempotent_key, one per request. The last one is repeated if there are more requests than replies. */
  def reply(idempotentKey: String, replies: FakeReply*): FakeHttpScenario = {
    script.put(idempotentKey, replies.toList)
    this
  }

  /** Reply for the keys that have no script, FakeReply.Ok() unless told otherwise. */
  def defaultReply(reply: FakeReply): FakeHttpScenario = {
    fallback = reply
    this
  }

  /** Every request that reached the client, retries included, in arrival order. */
  def requests: Seq[MyEventRecord] = received.asScala.toList

  def requestedKeys: Seq[String] = requests.map(getIdempotentNotificationKey)

  def requestCount: Int = received.size

  def factory: HttpClientFactory = FakeHttpClientFactory(id)

  private[support] def onRequest(record: MyEventRecord): FakeReply = {
    received.add(record)
    var next: FakeReply = fallback
    script.computeIfPresent(
      getIdempotentNotificationKey(record),
      (_, replies) =>
        replies match {
          case last :: Nil  => next = last; replies
          case head :: tail => next = head; tail
          case Nil          => replies
        }
    )
    next
  }
}

object FakeHttpScenario {
  private val registry = new ConcurrentHashMap[String, FakeHttpScenario]()

  def create(): FakeHttpScenario = {
    val scenario = new FakeHttpScenario(UUID.randomUUID().toString)
    registry.put(scenario.id, scenario)
    scenario
  }

  private[support] def lookup(id: String): FakeHttpScenario =
    Option(registry.get(id)).getOrElse(throw new IllegalStateException(s"No FakeHttpScenario '$id' in this JVM"))
}

/** Only the id of the scenario is serialized. */
final case class FakeHttpClientFactory(scenarioId: String) extends HttpClientFactory {
  override def create(mediationConfig: MediationConfig): AbstractHttpClient = new FakeHttpClient(FakeHttpScenario.lookup(scenarioId))
}

/**
 * In-memory [[AbstractHttpClient]]: no sockets, replies scripted per idempotent_key by a [[FakeHttpScenario]].
 *
 * The response mimics https://jsonplaceholder.typicode.com/posts, see [[FakeHttpClient.okResponse]].
 */
final class FakeHttpClient(scenario: FakeHttpScenario) extends AbstractHttpClient {
  scenario.clientsCreated.incrementAndGet()

  override def sendPushWithFutureResponse(record: OutputBer): FutureKVOutputBerAndHttpResponse =
    scenario.onRequest(record) match {
      case FakeReply.Ok(delay) =>
        FakeHttpClient.completeAfter(delay, Success(KV.of(record, FakeHttpClient.okResponse(record))))
      case FakeReply.AsyncFailure(delay, msg) => FakeHttpClient.completeAfter(delay, Failure(new RuntimeException(msg)))
      case FakeReply.SyncFailure(msg)         => throw new RuntimeException(msg)
    }

  override def close(): Unit = scenario.clientsClosed.incrementAndGet()
}

object FakeHttpClient {
  val OK_ID = 101

  def okResponse(record: MyEventRecord): NotificationResponse = NotificationResponse(
    OK_ID,
    title = record.getNotification.getId.toString,
    body = record.getNotification.getMessage.toString,
    userId = record.getCustomer.getId.toString.toInt
  )

  private val scheduler = Executors.newScheduledThreadPool(
    4,
    new ThreadFactory {
      override def newThread(r: Runnable): Thread = {
        val thread = new Thread(r, "fake-http-client")
        thread.setDaemon(true)
        thread
      }
    }
  )

  private def completeAfter(delay: FiniteDuration, result: Try[KVOutputBerAndHttpResponse]): FutureKVOutputBerAndHttpResponse =
    if (delay.length == 0) Future.fromTry(result)
    else {
      val promise = Promise[KVOutputBerAndHttpResponse]()
      scheduler.schedule(new Runnable { override def run(): Unit = promise.complete(result) }, delay.toMillis, TimeUnit.MILLISECONDS)
      promise.future
    }
}

/**
 * An [[AbstractHttpClient]] whose responses arrive when the test says so: `respond` and `fail` complete the oldest pending request of
 * an idempotent_key.
 *
 * It is the test that holds the Promises, so it cannot be serialized: use it with the [[StateAsyncDoFnHarness]], never in a pipeline.
 */
final class ManualHttpClient extends AbstractHttpClient {
  private val pending = new ConcurrentHashMap[String, ConcurrentLinkedQueue[(MyEventRecord, Promise[KVOutputBerAndHttpResponse])]]()
  private val received = new ConcurrentLinkedQueue[MyEventRecord]()
  @volatile var closed = false

  override def sendPushWithFutureResponse(record: OutputBer): FutureKVOutputBerAndHttpResponse = {
    received.add(record)
    val promise = Promise[KVOutputBerAndHttpResponse]()
    pending.computeIfAbsent(getIdempotentNotificationKey(record), _ => new ConcurrentLinkedQueue()).add((record, promise))
    promise.future
  }

  override def close(): Unit = closed = true

  def requestedKeys: Seq[String] = received.asScala.toList.map(getIdempotentNotificationKey)

  /** idempotent_keys with a request that has not been answered yet. */
  def inFlight: Set[String] = pending.asScala.collect { case (key, requests) if !requests.isEmpty => key }.toSet

  def respond(idempotentKey: String): Unit = {
    val (record, promise) = next(idempotentKey)
    promise.success(KV.of(record, FakeHttpClient.okResponse(record)))
  }

  def fail(idempotentKey: String, cause: Throwable = new RuntimeException("async boom")): Unit = next(idempotentKey)._2.failure(cause)

  /** The DoFn is handed over to the harness as it is, this factory is never serialized. */
  def factory: HttpClientFactory = new HttpClientFactory {
    override def create(mediationConfig: MediationConfig): AbstractHttpClient = ManualHttpClient.this
  }

  private def next(idempotentKey: String): (MyEventRecord, Promise[KVOutputBerAndHttpResponse]) =
    Option(pending.get(idempotentKey))
      .flatMap(requests => Option(requests.poll()))
      .getOrElse(throw new IllegalStateException(s"No request in flight for $idempotentKey"))
}
