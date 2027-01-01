package mediation

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.MediationService.applyBerKVState
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.{getIdempotentNotificationKey, newBerWithInitalLoadEventId}
import com.db.myproject.mediation.http.StateAsyncParDoWithHttpHandler
import com.db.myproject.mediation.testing.NotificationsMockData.{mockNotification, not_sent_debit_abuela, not_sent_debit_quique}
import com.spotify.scio.ScioContext
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.testing.{testStreamOf, PipelineSpec, TestStreamScioContext}
import com.spotify.scio.values.SCollection
import mediation.support.FakeHttpScenario
import mediation.support.MediationTestKit._
import org.apache.beam.sdk.testing.TestStream
import org.apache.beam.sdk.values.KV
import org.joda.time.{Duration, Instant}

/**
 * The State & Timer pattern on its own: a `TestStream` is the PubSub subscription, a [[FakeHttpScenario]] is the endpoint.
 *
 *   - State: the idempotent_key of every notification that has been sent, it turns the next ones into DUPLICATE.
 *   - Timer: the TTL of that State. It is a processing time timer, so the tests move the clock with `advanceProcessingTime`: nobody
 *     waits for the 120 seconds of test.conf.
 */
class StateAndTimerSpec extends PipelineSpec {
  private val ttlSeconds = 120
  private val ttl = Duration.standardSeconds(ttlSeconds)
  private val baseTime = new Instant(0)

  private val quique = not_sent_debit_quique
  private val abuela = not_sent_debit_abuela
  private val quiqueKey = "unique_kcop-1"
  private val abuelaKey = "unique_abu-2"

  private def handler(http: FakeHttpScenario, applyInitialLoad: Boolean = false) =
    new StateAsyncParDoWithHttpHandler(testConfig(ttlSeconds), applyInitialLoad, http.factory)

  /** GlobalWindow + idempotent_key + State & Timer, as in MediationService: (idempotent_key, SENT | DUPLICATE | KO) */
  private def outcomes(
    sc: ScioContext,
    stream: TestStream[MyEventRecord],
    handler: StateAsyncParDoWithHttpHandler
  ): SCollection[(String, String)] = {
    val keyedNotifications = MediationService
      .mapWithIdempotentKeyAndGlobalWindow(sc.testStream(stream), getIdempotentNotificationKey)
      .map(ber => KV.of(ber._1, ber._2))
    applyBerKVState(handler, keyedNotifications).map(kv => keyAndOutcome(kv))
  }

  "The State" should "send a notification once and flag the next ones with the same idempotent_key as duplicates" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique)
      .addElements(quique, quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http)) should containInAnyOrder(Seq((quiqueKey, SENT), (quiqueKey, DUPLICATE), (quiqueKey, DUPLICATE)))
    }

    http.requestedKeys shouldBe Seq(quiqueKey)
  }

  it should "be kept per idempotent_key" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique, abuela)
      .addElements(abuela, quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http)) should containInAnyOrder(
        Seq((quiqueKey, SENT), (abuelaKey, SENT), (quiqueKey, DUPLICATE), (abuelaKey, DUPLICATE))
      )
    }

    http.requestedKeys should contain theSameElementsAs Seq(quiqueKey, abuelaKey)
  }

  it should "only need the idempotent_key of a notification: Event.id is optional" in {
    val http = FakeHttpScenario.create()
    val noEventId = mockNotification("no_event_id", 7, eventId = null)
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(noEventId)
      .addElements(noEventId)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http, applyInitialLoad = true)) should containInAnyOrder(
        Seq(("no_event_id-7", SENT), ("no_event_id-7", DUPLICATE))
      )
    }

    http.requestedKeys shouldBe Seq("no_event_id-7")
  }

  "The Timer" should "keep the State until the TTL is over" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique)
      .advanceProcessingTime(ttl.minus(Duration.standardSeconds(1)))
      .addElements(quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http)) should containInAnyOrder(Seq((quiqueKey, SENT), (quiqueKey, DUPLICATE)))
    }

    http.requestCount shouldBe 1
  }

  it should "clear the State once the TTL is over, so the same idempotent_key is sent again" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique)
      .advanceProcessingTime(ttl.plus(Duration.standardSeconds(1)))
      .addElements(quique)
      .addElements(quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http)) should containInAnyOrder(Seq((quiqueKey, SENT), (quiqueKey, SENT), (quiqueKey, DUPLICATE)))
    }

    http.requestedKeys shouldBe Seq(quiqueKey, quiqueKey)
  }

  it should "count the TTL from the notification that was sent: duplicates do not extend it" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique) // sent, TTL until second 120
      .advanceProcessingTime(Duration.standardSeconds(80))
      .addElements(quique) // second 80: duplicate
      .advanceProcessingTime(Duration.standardSeconds(50))
      .addElements(quique) // second 130: sent again. It would be a duplicate until second 200 if the duplicate had reset the TTL
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http)) should containInAnyOrder(Seq((quiqueKey, SENT), (quiqueKey, DUPLICATE), (quiqueKey, SENT)))
    }

    http.requestCount shouldBe 2
  }

  it should "expire each idempotent_key on its own" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique) // TTL until second 120
      .advanceProcessingTime(Duration.standardSeconds(100))
      .addElements(abuela) // TTL until second 220
      .advanceProcessingTime(Duration.standardSeconds(30))
      .addElements(quique, abuela) // second 130: only the TTL of quique is over
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http)) should containInAnyOrder(
        Seq((quiqueKey, SENT), (abuelaKey, SENT), (quiqueKey, SENT), (abuelaKey, DUPLICATE))
      )
    }

    http.requestedKeys should contain theSameElementsAs Seq(quiqueKey, abuelaKey, quiqueKey)
  }

  "The initial load" should "store the historical notifications in the State without sending them" in {
    val http = FakeHttpScenario.create()
    val historicalQuique = newBerWithInitalLoadEventId(quique) // Event.id=INITIAL_LOAD_11
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(historicalQuique)
      .addElements(quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http, applyInitialLoad = true)) should containInAnyOrder(
        Seq((quiqueKey, DUPLICATE), (quiqueKey, DUPLICATE))
      )
    }

    http.requestCount shouldBe 0
  }

  it should "be released by the TTL like any other State" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(newBerWithInitalLoadEventId(quique))
      .advanceProcessingTime(ttl.plus(Duration.standardSeconds(1)))
      .addElements(quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http, applyInitialLoad = true)) should containInAnyOrder(Seq((quiqueKey, DUPLICATE), (quiqueKey, SENT)))
    }

    http.requestedKeys shouldBe Seq(quiqueKey)
  }

  it should "be ignored when applyInitialLoad is off: an INITIAL_LOAD notification is sent as any other" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(newBerWithInitalLoadEventId(quique))
      .addElements(quique)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(sc, stream, handler(http, applyInitialLoad = false)) should containInAnyOrder(Seq((quiqueKey, SENT), (quiqueKey, DUPLICATE)))
    }

    http.requestCount shouldBe 1
  }
}
