package mediation

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.newBerWithInitalLoadEventId
import com.db.myproject.mediation.http.StateAsyncParDoWithHttpHandler
import com.db.myproject.mediation.testing.NotificationsMockData.mockNotification
import com.db.myproject.mediation.testing.OutcomeRecorder.Recorded
import com.db.myproject.mediation.testing.{MediationOutcome, MediationServiceLocal, OutcomeRecorder}
import com.db.myproject.streaming.utils.WindowUtils.Windowing
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.testing.{testStreamOf, PipelineSpec, TestStreamScioContext}
import mediation.support.MediationTestKit._
import mediation.support.{FakeHttpScenario, FakeReply}
import org.apache.beam.sdk.values.TimestampedValue
import org.joda.time.{Duration, Instant}

import java.nio.file.Paths

/**
 * What is sent, held back as a duplicate and sent again, second by second, through the whole `MediationService.mediate`.
 *
 * Each test leaves what became of its notifications in target/outcomes, as JSON.
 */
class DuplicatesSpec extends PipelineSpec {
  private val start = new Instant(0)
  private val millisecond = Duration.millis(1)

  /**
   * Runs the pipeline as if it was live: a notification arrives at its second, and event time and processing time are the same clock.
   *
   * @return
   *   what became of each notification, once per window
   */
  private def run(
    notifications: Seq[(Int, MyEventRecord)],
    http: FakeHttpScenario,
    ttlSeconds: Int,
    windowing: Windowing = Windowing.Global
  ): Seq[Recorded] = {
    val previousSeconds = -1 +: notifications.map { case (second, _) => second }
    val stream = notifications.zip(previousSeconds).foldLeft(testStreamOf[MyEventRecord].advanceWatermarkTo(start)) {
      case (live, ((second, notification), previous)) =>
        val now = start.plus(Duration.standardSeconds(second))
        live
          .advanceProcessingTime(Duration.standardSeconds(second - previous).minus(millisecond))
          .advanceWatermarkTo(now)
          .addElements(TimestampedValue.of(notification, now))
          .advanceProcessingTime(millisecond) // the trigger of the window lets it through
    }

    val recorder = OutcomeRecorder.create()
    val config = testConfig(ttlSeconds)
    runWithContext { sc =>
      val mediated = MediationService.mediate(
        sc.testStream(stream.advanceWatermarkToInfinity),
        None,
        new StateAsyncParDoWithHttpHandler(config, true, http.factory),
        MediationService.expiringHistoricalTime(config),
        windowing
      )
      recorder.record(mediated.notificationsForAnalytics)
    }
    recorder.recorded
  }

  /** (second, outcome) of each notification of a key */
  private def timeline(recorded: Seq[Recorded], key: String): Seq[(Int, String)] =
    recorded.filter(_.key == key).map(event => (second(event.timestamp), event.outcome))

  private def second(instant: Instant): Int = new Duration(start, instant).getStandardSeconds.toInt

  private def write(name: String, ttlSeconds: Int, runs: (Windowing, Seq[Recorded])*): Unit =
    OutcomeRecorder.writeJson(Paths.get("target", "outcomes", s"$name.json"), ttlSeconds, runs: _*)

  "A notification" should "cost one request per TTL, not extended by a duplicate nor cut short by a KO" in {
    val http = FakeHttpScenario.create().reply("tx-2-3", FakeReply.AsyncFailure(), FakeReply.Ok())
    // the stream of MediationServiceLocal: 3 notifications taking turns, one per second
    val notifications = (0 until 24).map(n => n -> MediationServiceLocal.notification(n.toLong, uniqueKeys = 3))

    val recorded = run(notifications, http, ttlSeconds = 10)

    write("state-and-ttl", ttlSeconds = 10, Windowing.Global -> recorded)
    http.requestedKeys shouldBe Seq("tx-0-1", "tx-1-2", "tx-2-3", "tx-0-1", "tx-1-2", "tx-2-3")
    def every3Seconds(from: Int, first: String) =
      Seq(first, DUPLICATE, DUPLICATE, DUPLICATE, SENT, DUPLICATE, DUPLICATE, DUPLICATE).zipWithIndex.map { case (outcome, i) =>
        (from + 3 * i, outcome)
      }
    timeline(recorded, "tx-0-1") shouldBe every3Seconds(from = 0, first = SENT)
    timeline(recorded, "tx-1-2") shouldBe every3Seconds(from = 1, first = SENT)
    timeline(recorded, "tx-2-3") shouldBe every3Seconds(from = 2, first = KO)
  }

  it should "cost one request per window too: 1 with the GlobalWindow, 2 with fixed, 3 with sliding" in {
    val notifications = Seq(7, 8, 12).map(second => second -> mockNotification("tx-1", 1, eventId = second.toString))
    val tenSeconds = Duration.standardSeconds(10)
    val windowings = Seq(Windowing.Global, Windowing.Fixed(tenSeconds), Windowing.Sliding(tenSeconds, Duration.standardSeconds(5)))

    val (runs, requests) = windowings.map { windowing =>
      val http = FakeHttpScenario.create()
      val recorded = run(notifications, http, ttlSeconds = 120, windowing)
      (windowing -> recorded, http.requestCount)
    }.unzip

    write("windows-and-state", ttlSeconds = 120, runs: _*)
    requests shouldBe Seq(1, 2, 3)
    val byWindow = runs.map { case (_, recorded) =>
      recorded.map(event => (event.window.map(window => second(window.start)), second(event.timestamp), event.outcome))
    }
    byWindow shouldBe Seq(
      Seq((None, 7, SENT), (None, 8, DUPLICATE), (None, 12, DUPLICATE)),
      Seq((Some(0), 7, SENT), (Some(0), 8, DUPLICATE), (Some(10), 12, SENT)),
      Seq(
        (Some(0), 7, SENT),
        (Some(0), 8, DUPLICATE),
        (Some(5), 7, SENT),
        (Some(5), 8, DUPLICATE),
        (Some(5), 12, DUPLICATE),
        (Some(10), 12, SENT)
      )
    )
  }

  "Each key" should "have its own TTL, and an initial load should hold its key without a request" in {
    val http = FakeHttpScenario.create()
    val first = mockNotification("tx-1", 1)
    val second = mockNotification("tx-2", 2)
    val historical = mockNotification("tx-3", 3)
    // the scenarios of StateAndTimerSpec, with the same TTL
    val notifications = Seq(
      0 -> first,
      10 -> newBerWithInitalLoadEventId(historical),
      70 -> historical,
      80 -> first, // it does not renew the TTL, or second 130 would be a duplicate
      100 -> second,
      130 -> first,
      135 -> second, // the TTL of tx-1 is over, not the one of tx-2
      140 -> historical
    )

    val recorded = run(notifications, http, ttlSeconds = 120)

    write("state-and-timer", ttlSeconds = 120, Windowing.Global -> recorded)
    http.requestedKeys shouldBe Seq("tx-1-1", "tx-2-2", "tx-1-1", "tx-3-3")
    timeline(recorded, "tx-1-1") shouldBe Seq((0, SENT), (80, DUPLICATE), (130, SENT))
    timeline(recorded, "tx-2-2") shouldBe Seq((100, SENT), (135, DUPLICATE))
    timeline(recorded, "tx-3-3") shouldBe Seq((10, MediationOutcome.LOADED), (70, DUPLICATE), (140, SENT))
  }
}
