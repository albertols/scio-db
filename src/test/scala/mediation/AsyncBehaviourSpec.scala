package mediation

import com.db.myproject.mediation.http.StateAndTimerType.KVOutputBerAndHttpResponse
import com.db.myproject.mediation.http.{RetryPolicy, StateAsyncParDoWithHttpHandler}
import com.db.myproject.mediation.testing.NotificationsMockData.mockNotification
import mediation.support.MediationTestKit._
import mediation.support.StateAsyncDoFnHarness.{FINISH_BUNDLE, PROCESS_ELEMENT}
import mediation.support.{FakeHttpClient, FakeHttpScenario, FakeReply, ManualHttpClient, StateAsyncDoFnHarness}
import org.apache.beam.sdk.transforms.windowing.IntervalWindow
import org.apache.beam.sdk.values.KV
import org.joda.time.{Duration, Instant}
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.JavaConverters._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise}

/**
 * The asynchronous side of StateBaseAsyncDoFn, driven by hand with a [[StateAsyncDoFnHarness]]: several notifications in the same
 * bundle, as on Dataflow, and a [[ManualHttpClient]] whose responses arrive exactly when each test wants.
 *
 * {{{
 *   @StartBundle
 *   @ProcessElement  x N   the request leaves, nobody waits for the response. Responses that are already back are flushed
 *   @FinishBundle          waits for the responses that are still pending and flushes them
 * }}}
 */
class AsyncBehaviourSpec extends AnyFlatSpec with Matchers with Eventually {
  private val ttlSeconds = 120
  private val tx1 = mockNotification("tx-1", 1)
  private val tx2 = mockNotification("tx-2", 2)
  private val tx3 = mockNotification("tx-3", 3)

  /** long enough to notice that something is (still) blocked, short enough for a unit test */
  private val aWhile = 300.millis

  private def newHarness(http: ManualHttpClient): StateAsyncDoFnHarness = {
    val harness = new StateAsyncDoFnHarness(new StateAsyncParDoWithHttpHandler(testConfig(ttlSeconds), false, http.factory))
    harness.setup()
    harness.startBundle()
    harness
  }

  private def newHarness(http: FakeHttpScenario, retryNotifications: Boolean = false, retryPolicy: RetryPolicy = RetryPolicy.DEFAULT) = {
    val harness = new StateAsyncDoFnHarness(
      new StateAsyncParDoWithHttpHandler(testConfig(ttlSeconds, retryNotifications), false, http.factory, retryPolicy)
    )
    harness.setup()
    harness.startBundle()
    harness
  }

  "@ProcessElement" should "send the request and come back without waiting for the response" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)

    harness.process(tx1) // it would hang here forever if it waited: nobody has answered yet

    http.inFlight shouldBe Set("tx-1-1")
    harness.emitted shouldBe empty
  }

  it should "keep the requests of a bundle in flight at the same time" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)

    harness.process(tx1)
    harness.process(tx2)
    harness.process(tx3)

    http.inFlight shouldBe Set("tx-1-1", "tx-2-2", "tx-3-3")
    harness.emitted shouldBe empty
  }

  it should "flush the responses that are already back, each one with the timestamp and window of its own notification" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)
    val window1 = new IntervalWindow(new Instant(0), new Instant(10000))
    val window2 = new IntervalWindow(new Instant(10000), new Instant(20000))

    harness.process(tx1, new Instant(1000), window1)
    http.respond("tx-1-1")
    harness.process(tx2, new Instant(12000), window2) // the response of tx-1 is flushed while tx-2 is being processed

    harness.emitted.map(e => (e.key, e.outcome, e.timestamp, e.window, e.during)) shouldBe Seq(
      ("tx-1-1", SENT, new Instant(1000), window1, PROCESS_ELEMENT)
    )
  }

  "@FinishBundle" should "wait for the responses that are still pending, in whatever order they arrive" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)
    harness.process(tx1)
    harness.process(tx2)
    harness.process(tx3)

    val finishBundle = Future(harness.finishBundle())
    Thread.sleep(aWhile.toMillis)
    finishBundle.isCompleted shouldBe false

    http.respond("tx-3-3")
    http.respond("tx-1-1")
    Thread.sleep(aWhile.toMillis)
    finishBundle.isCompleted shouldBe false // tx-2 is still missing

    http.respond("tx-2-2")
    Await.result(finishBundle, 5.seconds)

    harness.outcomes should contain theSameElementsAs Seq(("tx-1-1", SENT), ("tx-2-2", SENT), ("tx-3-3", SENT))
    harness.emitted.map(_.during).distinct shouldBe Seq(FINISH_BUNDLE)
  }

  it should "emit every response with the timestamp and window of its own notification" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)
    val window1 = new IntervalWindow(new Instant(0), new Instant(10000))
    val window2 = new IntervalWindow(new Instant(10000), new Instant(20000))
    harness.process(tx1, new Instant(1000), window1)
    harness.process(tx2, new Instant(12000), window2)

    http.respond("tx-2-2")
    http.respond("tx-1-1")
    harness.finishBundle()

    harness.emitted.map(e => (e.key, e.timestamp, e.window)) should contain theSameElementsAs Seq(
      ("tx-1-1", new Instant(1000), window1),
      ("tx-2-2", new Instant(12000), window2)
    )
  }

  it should "keep waiting for the pending responses when another request of the bundle has failed" in {
    // the order in which the DoFn looks at its futures is random: repeat to cover both
    (1 to 10).foreach { _ =>
      val http = new ManualHttpClient
      val harness = newHarness(http)
      harness.process(tx1)
      harness.process(tx2)

      http.fail("tx-1-1")
      val finishBundle = Future(harness.finishBundle())
      Thread.sleep(aWhile.toMillis)
      withClue("the bundle finished while tx-2 was still in flight, its response is lost: ") {
        finishBundle.isCompleted shouldBe false
      }

      http.respond("tx-2-2")
      Await.result(finishBundle, 5.seconds)
      harness.outcomes should contain(("tx-2-2", SENT))
    }
  }

  it should "wait for every Future of a bundle, however big, even when some of them have already failed" in {
    val handler = new StateAsyncParDoWithHttpHandler(testConfig(ttlSeconds), false, new ManualHttpClient().factory)
    val response = KV.of(tx1, FakeHttpClient.okResponse(tx1))
    val (failing, pending) = Vector.fill(50000)(Promise[KVOutputBerAndHttpResponse]()).splitAt(100)

    val waiting = Future(handler.waitForFutures((failing ++ pending).map(_.future).asJava))
    failing.foreach(_.failure(new RuntimeException("async boom")))
    Thread.sleep(aWhile.toMillis)
    withClue("it stopped waiting at the first failure, with 49900 requests still in flight: ") {
      waiting.isCompleted shouldBe false
    }

    pending.reverse.foreach(_.success(response))
    Await.result(waiting, 30.seconds)
  }

  "A request that fails" should "be emitted as KO, the endpoint did not get the notification" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)
    harness.process(tx1)

    http.fail("tx-1-1")
    harness.finishBundle()

    harness.outcomes shouldBe Seq(("tx-1-1", KO))
  }

  it should "stay in the State: the same idempotent_key is a duplicate until the TTL is over" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)
    harness.process(tx1)
    http.fail("tx-1-1")
    harness.finishBundle()

    harness.startBundle()
    harness.process(tx1)
    harness.finishBundle()

    harness.outcomes shouldBe Seq(("tx-1-1", KO), ("tx-1-1", DUPLICATE))
    http.requestedKeys shouldBe Seq("tx-1-1")
  }

  "A client that throws" should "be emitted as KO" in {
    val http = FakeHttpScenario.create().defaultReply(FakeReply.SyncFailure())
    val harness = newHarness(http)

    harness.process(tx1)
    harness.finishBundle()

    harness.outcomes shouldBe Seq(("tx-1-1", KO))
    http.requestCount shouldBe 1
  }

  "retry-notifications" should "try again when the client throws, and send the notification if it finally works" in {
    val http = FakeHttpScenario.create().reply("tx-1-1", FakeReply.SyncFailure(), FakeReply.SyncFailure(), FakeReply.Ok())
    val harness = newHarness(http, retryNotifications = true, RetryPolicy(maxRetries = 3, backoff = 10.millis))

    harness.process(tx1)
    harness.finishBundle()

    harness.outcomes shouldBe Seq(("tx-1-1", SENT))
    http.requestCount shouldBe 3
  }

  it should "give up after maxRetries and emit a KO" in {
    val http = FakeHttpScenario.create().defaultReply(FakeReply.SyncFailure())
    val harness = newHarness(http, retryNotifications = true, RetryPolicy(maxRetries = 2, backoff = 10.millis))

    harness.process(tx1)
    harness.finishBundle()

    harness.outcomes shouldBe Seq(("tx-1-1", KO))
    http.requestCount shouldBe 3 // the first attempt and 2 retries
  }

  it should "wait for the backoff of its retries inside @ProcessElement: the bundle is held meanwhile" in {
    val http = FakeHttpScenario.create().reply("tx-1-1", FakeReply.SyncFailure(), FakeReply.SyncFailure(), FakeReply.Ok())
    val backoff = 100.millis
    val harness = newHarness(http, retryNotifications = true, RetryPolicy(maxRetries = 3, backoff = backoff))

    val start = System.nanoTime()
    harness.process(tx1)
    val elapsed = (System.nanoTime() - start).nanos

    http.requestCount shouldBe 3 // all of them before @ProcessElement comes back
    elapsed should be >= backoff
  }

  it should "not retry a request whose Future fails: only what the client throws is retried" in {
    val http = FakeHttpScenario.create().defaultReply(FakeReply.AsyncFailure())
    val harness = newHarness(http, retryNotifications = true, RetryPolicy(maxRetries = 3, backoff = 10.millis))

    harness.process(tx1)
    harness.finishBundle()

    harness.outcomes shouldBe Seq(("tx-1-1", KO))
    http.requestCount shouldBe 1
  }

  "The TTL Timer" should "be set when a notification is sent and clear the State when it fires" in {
    val http = new ManualHttpClient
    val harness = newHarness(http)
    harness.processingTime = new Instant(1000000)

    harness.process(tx1)
    http.respond("tx-1-1")
    harness.finishBundle()

    harness.timerTarget("tx-1-1") shouldBe Some(new Instant(1000000).plus(Duration.standardSeconds(ttlSeconds)))
    harness.state("tx-1-1") should have size 1

    harness.advanceProcessingTime(Duration.standardSeconds(ttlSeconds))
    harness.state("tx-1-1") shouldBe empty
  }

  "The HTTP client" should "be created once per handler and closed when the handler is torn down" in {
    val http = FakeHttpScenario.create()
    val otherHttp = FakeHttpScenario.create()
    val harness = newHarness(http)
    val otherHarness = newHarness(otherHttp)

    harness.process(tx1)
    otherHarness.process(tx1)
    harness.finishBundle()
    otherHarness.finishBundle()

    // each handler has its own client, even though both are the same DoFn class in the same JVM
    (http.clientsCreated.get, http.requestCount) shouldBe ((1, 1))
    (otherHttp.clientsCreated.get, otherHttp.requestCount) shouldBe ((1, 1))

    harness.teardown()
    http.clientsClosed.get shouldBe 1
    otherHttp.clientsClosed.get shouldBe 0
    otherHarness.teardown()
    otherHttp.clientsClosed.get shouldBe 1
  }
}
