package mediation

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.MediationService.applyBerKVState
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.getIdempotentNotificationKey
import com.db.myproject.mediation.http.StateAsyncParDoWithHttpHandler
import com.db.myproject.mediation.testing.NotificationsMockData.not_sent_debit_quique
import com.db.myproject.streaming.utils.WindowUtils.Windowing
import com.spotify.scio.ScioContext
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.testing.{testStreamOf, PipelineSpec, TestStreamScioContext}
import com.spotify.scio.values.SCollection
import mediation.support.FakeHttpScenario
import mediation.support.MediationTestKit._
import org.apache.beam.sdk.testing.TestStream
import org.apache.beam.sdk.transforms.windowing.IntervalWindow
import org.apache.beam.sdk.values.{KV, TimestampedValue}
import org.joda.time.{Duration, Instant}

/**
 * Beam keeps the State of a stateful DoFn per key AND window, so the window that is applied before the State & Timer decides how far
 * the duplicate detection reaches:
 *
 * {{{
 *   event time        0s        5s        10s       15s       20s
 *   GlobalWindow      |------------------ one State, cleared by the TTL Timer ------------------>
 *   FixedWindows      |------ State ------|------ State ------|
 *   SlidingWindows    |------ State ------|
 *   (10s every 5s)              |------ State ------|
 *                                         |------ State ------|
 * }}}
 *
 * That is why MediationService uses the GlobalWindow: with any other window the same notification is sent again.
 */
class WindowingSpec extends PipelineSpec {
  private val quique = not_sent_debit_quique
  private val quiqueKey = "unique_kcop-1"
  private val tenSeconds = Duration.standardSeconds(10)
  private val fiveSeconds = Duration.standardSeconds(5)

  private def at(record: MyEventRecord, seconds: Long): TimestampedValue[MyEventRecord] =
    TimestampedValue.of(record, new Instant(seconds * 1000))

  private def handler(http: FakeHttpScenario) = new StateAsyncParDoWithHttpHandler(testConfig(ttlSeconds = 120), false, http.factory)

  private def stateAndTimer(
    sc: ScioContext,
    stream: TestStream[MyEventRecord],
    windowing: Windowing,
    http: FakeHttpScenario
  ): SCollection[(String, String)] = {
    val keyedNotifications = MediationService
      .mapWithIdempotentKeyAndWindow(sc.testStream(stream), getIdempotentNotificationKey, windowing = windowing)
      .map(ber => KV.of(ber._1, ber._2))
    applyBerKVState(handler(http), keyedNotifications).map(kv => keyAndOutcome(kv))
  }

  /** ("[0s, 10s)", idempotent_key, SENT | DUPLICATE | KO): the window in which each outcome was emitted */
  private def perWindow(outcomes: SCollection[(String, String)]): SCollection[(String, String, String)] =
    outcomes.withWindow[IntervalWindow].map { case ((key, outcome), window) =>
      (s"[${window.start.getMillis / 1000}s, ${window.end.getMillis / 1000}s)", key, outcome)
    }

  "The GlobalWindow" should "keep a single State per idempotent_key, however far apart in event time the notifications are" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(new Instant(0))
      .addElements(at(quique, 7))
      .addElements(at(quique, 8))
      .addElements(at(quique, 12))
      .addElements(at(quique, 3600))
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      stateAndTimer(sc, stream, Windowing.Global, http) should containInAnyOrder(
        Seq((quiqueKey, SENT), (quiqueKey, DUPLICATE), (quiqueKey, DUPLICATE), (quiqueKey, DUPLICATE))
      )
    }

    http.requestCount shouldBe 1
  }

  "FixedWindows" should "detect the duplicates of a window, and send the same notification again in the next one" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(new Instant(0))
      .addElements(at(quique, 7))
      .addElements(at(quique, 8))
      .addElements(at(quique, 12)) // next window, with a State of its own
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      perWindow(stateAndTimer(sc, stream, Windowing.Fixed(tenSeconds), http)) should containInAnyOrder(
        Seq(
          ("[0s, 10s)", quiqueKey, SENT),
          ("[0s, 10s)", quiqueKey, DUPLICATE),
          ("[10s, 20s)", quiqueKey, SENT)
        )
      )
    }

    http.requestCount shouldBe 2
  }

  "SlidingWindows" should "send a notification once per window it belongs to: a single notification is already a duplicate" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(new Instant(0))
      .addElements(at(quique, 7)) // second 7 is in [0s, 10s) and in [5s, 15s)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      perWindow(stateAndTimer(sc, stream, Windowing.Sliding(tenSeconds, fiveSeconds), http)) should containInAnyOrder(
        Seq(
          ("[0s, 10s)", quiqueKey, SENT),
          ("[5s, 15s)", quiqueKey, SENT)
        )
      )
    }

    http.requestedKeys shouldBe Seq(quiqueKey, quiqueKey)
  }

  it should "detect duplicates only inside each window" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(new Instant(0))
      .addElements(at(quique, 7)) // [0s, 10s) and [5s, 15s): sent twice
      .addElements(at(quique, 8)) // [0s, 10s) and [5s, 15s): duplicate in both
      .addElements(at(quique, 12)) // [5s, 15s): duplicate, [10s, 20s): sent for the third time
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      perWindow(stateAndTimer(sc, stream, Windowing.Sliding(tenSeconds, fiveSeconds), http)) should containInAnyOrder(
        Seq(
          ("[0s, 10s)", quiqueKey, SENT),
          ("[5s, 15s)", quiqueKey, SENT),
          ("[0s, 10s)", quiqueKey, DUPLICATE),
          ("[5s, 15s)", quiqueKey, DUPLICATE),
          ("[5s, 15s)", quiqueKey, DUPLICATE),
          ("[10s, 20s)", quiqueKey, SENT)
        )
      )
    }

    http.requestCount shouldBe 3
  }
}
