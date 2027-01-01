package mediation

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.MediationService.MediationOutput
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.http.StateAsyncParDoWithHttpHandler
import com.db.myproject.mediation.testing.NotificationsMockData._
import com.db.myproject.streaming.utils.WindowUtils.Windowing
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.testing.{testStreamOf, PipelineSpec, TestStreamScioContext}
import com.spotify.scio.values.SCollection
import mediation.support.MediationTestKit._
import mediation.support.{FakeHttpScenario, FakeReply}
import org.apache.avro.file.DataFileReader
import org.apache.avro.specific.SpecificDatumReader
import org.apache.beam.sdk.values.TimestampedValue
import org.joda.time.{DateTime, Duration, Instant}

import java.nio.file.{Files, Path}
import scala.collection.JavaConverters._
import scala.concurrent.duration.DurationInt

/**
 * MediationService.mediate: the whole pipeline but its sources and sinks. A `TestStream` plays PubSub, a bounded SCollection plays the
 * "historical" notifications of GCS and a [[FakeHttpScenario]] plays the endpoint.
 */
class MediationPipelineSpec extends PipelineSpec {
  private val ttlSeconds = 120
  private val ttl = Duration.standardSeconds(ttlSeconds)
  private val aSecond = Duration.standardSeconds(1)
  private val baseTime = new Instant(0)
  private val notExpired = DateTime.now.plusDays(1)
  private val expired = DateTime.now.minusDays(1)

  private val quique = not_sent_debit_quique
  private val abuela = not_sent_debit_abuela
  private val quiqueKey = "unique_kcop-1"
  private val abuelaKey = "unique_abu-2"

  private val invalid = invalidNotification

  private def handler(http: FakeHttpScenario) = new StateAsyncParDoWithHttpHandler(testConfig(ttlSeconds), true, http.factory)

  /** invalid, but with a transactionId to tell it from the others */
  private def withoutNotificationId(transactionId: String): MyEventRecord = {
    val record = mockNotification(transactionId, 9)
    record.getNotification.setId(null)
    record
  }

  /** file name -> transactionId of the notifications in that avro file */
  private def transactionIdsPerFile(dir: Path): Map[String, Set[String]] = {
    val files = Files.list(dir)
    try
      files.iterator.asScala.map { file =>
        val reader = new DataFileReader[MyEventRecord](file.toFile, new SpecificDatumReader[MyEventRecord](classOf[MyEventRecord]))
        try file.getFileName.toString -> reader.iterator.asScala.map(_.getEvent.getTransactionId.toString).toSet
        finally reader.close()
      }.toMap
    finally files.close()
  }

  private def outcomes(output: MediationOutput): SCollection[(String, String)] =
    output.notificationsForAnalytics.map(analytics => keyAndOutcome(analytics))

  "mediate" should "send each notification once, whether its duplicates arrive together or later" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique, quique, abuela) // quique twice at once: distinctByKey keeps one of them before the State
      .advanceProcessingTime(aSecond)
      .addElements(quique) // later on: the State knows it
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val output = MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired)

      outcomes(output) should containInAnyOrder(Seq((quiqueKey, SENT), (abuelaKey, SENT), (quiqueKey, DUPLICATE)))
      output.koBers should beEmpty
    }

    http.requestedKeys should contain theSameElementsAs Seq(quiqueKey, abuelaKey)
  }

  it should "send a notification again once its TTL is over" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique)
      .advanceProcessingTime(aSecond) // the trigger of the GlobalWindow lets it through: sent, its TTL starts now
      .advanceProcessingTime(ttl.plus(aSecond)) // TTL is over
      .addElements(quique)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired)) should containInAnyOrder(
        Seq((quiqueKey, SENT), (quiqueKey, SENT))
      )
    }

    http.requestedKeys shouldBe Seq(quiqueKey, quiqueKey)
  }

  it should "keep the invalid notifications away from the endpoint: they are the KO output" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(invalid, quique)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val output = MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired)

      outcomes(output) should containInAnyOrder(Seq((quiqueKey, SENT)))
      output.koBers should containInAnyOrder(Seq(invalid))
    }

    http.requestedKeys shouldBe Seq(quiqueKey)
  }

  it should "emit a KO when the endpoint fails, and go on with the other notifications" in {
    val http = FakeHttpScenario.create().reply(quiqueKey, FakeReply.AsyncFailure(), FakeReply.Ok())
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique, abuela)
      .advanceProcessingTime(aSecond)
      .addElements(quique) // the failed request is still in the State: it is not sent again until the TTL is over
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired)) should containInAnyOrder(
        Seq((quiqueKey, KO), (abuelaKey, SENT), (quiqueKey, DUPLICATE))
      )
    }

    http.requestedKeys should contain theSameElementsAs Seq(quiqueKey, abuelaKey)
  }

  it should "wait for the slow responses: none is lost when the bundle ends before they are back" in {
    val http = FakeHttpScenario.create().defaultReply(FakeReply.Ok(300.millis))
    val notifications = (1 to 5).map(i => mockNotification(s"slow_$i", i))
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(notifications.head, notifications.tail: _*)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      outcomes(MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired)) should containInAnyOrder(
        (1 to 5).map(i => (s"slow_$i-$i", SENT))
      )
    }

    http.requestCount shouldBe 5
  }

  it should "mark the analytics record with the result of the request" in {
    val http = FakeHttpScenario.create().reply(abuelaKey, FakeReply.AsyncFailure())
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique, abuela)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val analytics = MediationService
        .mediate(sc.testStream(stream), None, handler(http), notExpired)
        .notificationsForAnalytics
        .values
        .map { record =>
          val notification = record.getNotification
          (record.getEvent.getTransactionId.toString, notification.getNhubSuccess.booleanValue, notification.getSuccessDescr.toString)
        }

      analytics should containInAnyOrder(
        Seq(
          ("unique_kcop", true, "tienes un cargo de 101.0 EUR en tu cuenta *67890. Si quieres puedes pagarlo a plazos."),
          ("unique_abu", false, "NHUB_KO")
        )
      )
    }
  }

  "sinkKoBers" should "write a file per window, with every invalid notification of that window" in {
    val http = FakeHttpScenario.create()
    val toxicDir = Files.createTempDirectory("mediation-toxic")
    def at(record: MyEventRecord, seconds: Long) = TimestampedValue.of(record, new Instant(seconds * 1000))
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(at(withoutNotificationId("toxic_a"), 1))
      .advanceProcessingTime(aSecond)
      .addElements(at(quique, 2))
      .advanceProcessingTime(aSecond)
      .addElements(at(withoutNotificationId("toxic_b"), 12)) // same window, later on
      .advanceProcessingTime(aSecond)
      .addElements(at(withoutNotificationId("toxic_c"), 40)) // next window
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val output = MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired)
      MediationService.sinkKoBers(output.koBers, s"$toxicDir/")
    }

    transactionIdsPerFile(toxicDir) shouldBe Map(
      "19700101T000000_000030.avro" -> Set("toxic_a", "toxic_b"),
      "19700101T000030_000100.avro" -> Set("toxic_c")
    )
    http.requestedKeys shouldBe Seq(quiqueKey)
  }

  "mediate with historical notifications" should "not send what is already in the historical" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique, abuela)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val historical = sc.parallelize(Seq(true_sent_debit_quique))
      val output = MediationService.mediate(sc.testStream(stream), Some(historical), handler(http), notExpired)

      outcomes(output) should containInAnyOrder(Seq((abuelaKey, SENT)))
      output.koBers should beEmpty
    }

    http.requestedKeys shouldBe Seq(abuelaKey)
  }

  it should "cope with duplicates inside the historical" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique, abuela)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val historical = sc.parallelize(Seq(true_sent_debit_quique, true_sent_debit_quique, quique))
      outcomes(MediationService.mediate(sc.testStream(stream), Some(historical), handler(http), notExpired)) should containInAnyOrder(
        Seq((abuelaKey, SENT))
      )
    }

    http.requestedKeys shouldBe Seq(abuelaKey)
  }

  it should "stop looking at the historical once expiringHistoricalTime is over: the State & Timer is on its own" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(quique)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val historical = sc.parallelize(Seq(true_sent_debit_quique))
      outcomes(MediationService.mediate(sc.testStream(stream), Some(historical), handler(http), expired)) should containInAnyOrder(
        Seq((quiqueKey, SENT))
      )
    }

    http.requestedKeys shouldBe Seq(quiqueKey)
  }

  "mediate with another window" should "keep the State per window: SlidingWindows send the same notification once per window" in {
    val http = FakeHttpScenario.create()
    val stream = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(baseTime)
      .addElements(TimestampedValue.of(quique, new Instant(7000))) // in [0s, 10s) and in [5s, 15s)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    runWithContext { sc =>
      val sliding = Windowing.Sliding(Duration.standardSeconds(10), Duration.standardSeconds(5))
      outcomes(MediationService.mediate(sc.testStream(stream), None, handler(http), notExpired, sliding)) should containInAnyOrder(
        Seq((quiqueKey, SENT), (quiqueKey, SENT))
      )
    }

    http.requestedKeys shouldBe Seq(quiqueKey, quiqueKey)
  }
}
