package com.db.myproject.mediation.testing

import com.db.myproject.mediation.MediationService.INITIAL_LOAD_PREFIX
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.getIdempotentNotificationKey
import com.db.myproject.mediation.notification.model.MyHttpResponse.NotificationResponse
import com.db.myproject.streaming.utils.WindowUtils.Windowing
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.values.SCollection
import org.apache.beam.sdk.transforms.windowing.{BoundedWindow, IntervalWindow}
import org.joda.time.Instant
import spray.json._

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import scala.collection.JavaConverters._

/**
 * Remembers what became of every notification of a pipeline, to assert on it or to write it as JSON.
 *
 * {{{
 *   val recorder = OutcomeRecorder.create()
 *   recorder.record(MediationService.mediate(...).notificationsForAnalytics)
 *   // run the pipeline...
 *   recorder.recorded   // Recorded("tx-0-1", 1970-01-01T00:00:07Z, Some([0s, 10s)), "SENT"), ...
 * }}}
 *
 * Only for the DirectRunner: the pipeline has to run in this JVM. Beam serializes the closures of a pipeline, so what travels with them
 * is the id of the recorder, never the recorder.
 */
final class OutcomeRecorder private (id: String) {
  private val events = new ConcurrentLinkedQueue[OutcomeRecorder.Recorded]()

  /** @param outcomes what [[com.db.myproject.mediation.MediationService.mediate]] gives back */
  def record(outcomes: SCollection[(NotificationResponse, MyEventRecord)]): Unit = {
    val recorderId = id // `this` must stay out of the closure
    outcomes.withWindow[BoundedWindow].withTimestamp.map { case (((response, notification), boundedWindow), timestamp) =>
      val window = boundedWindow match {
        case interval: IntervalWindow => Some(interval)
        case _                        => None
      }
      val outcome = OutcomeRecorder.outcome(response, notification)
      OutcomeRecorder
        .lookup(recorderId)
        .events
        .add(OutcomeRecorder.Recorded(getIdempotentNotificationKey(notification), timestamp, window, outcome))
    }
    ()
  }

  /** Everything recorded so far, by key, window and time. */
  def recorded: Seq[OutcomeRecorder.Recorded] =
    events.asScala.toList.sortBy(event => (event.key, event.window.map(_.start.getMillis), event.timestamp.getMillis))
}

object OutcomeRecorder {
  private val registry = new ConcurrentHashMap[String, OutcomeRecorder]()

  /**
   * @param timestamp
   *   event time of the notification
   * @param window
   *   None for the GlobalWindow
   * @param outcome
   *   SENT, DUPLICATE, KO or LOADED, see [[MediationOutcome]]
   */
  final case class Recorded(key: String, timestamp: Instant, window: Option[IntervalWindow], outcome: String)

  /** The pipeline does not tell a duplicate from an initial load: the Event.id does. */
  private def outcome(response: NotificationResponse, notification: MyEventRecord): String = {
    val isInitialLoad = Option(notification.getEvent.getId).exists(_.toString.startsWith(s"${INITIAL_LOAD_PREFIX}_"))
    MediationOutcome.of(response) match {
      case MediationOutcome.DUPLICATE if isInitialLoad => MediationOutcome.LOADED
      case outcome                                     => outcome
    }
  }

  /**
   * Writes what became of each notification as plain data.
   *
   * @param runs
   *   what each run recorded, with its windowing
   */
  def writeJson(path: Path, ttlSeconds: Int, runs: (Windowing, Seq[Recorded])*): Unit = {
    val json = JsObject(
      "ttlSeconds" -> JsNumber(ttlSeconds),
      "runs" -> JsArray(runs.map { case (windowing, recorded) =>
        JsObject("windowing" -> JsString(windowing.toString), "outcomes" -> JsArray(recorded.map(toJson).toVector))
      }.toVector)
    )
    Option(path.getParent).foreach(Files.createDirectories(_))
    Files.write(path, json.prettyPrint.getBytes(UTF_8))
    ()
  }

  private def toJson(event: Recorded): JsValue = JsObject(
    "key" -> JsString(event.key),
    "timestamp" -> JsString(event.timestamp.toString),
    "window" -> event.window.fold[JsValue](JsNull) { window =>
      JsObject("start" -> JsString(window.start.toString), "end" -> JsString(window.end.toString))
    },
    "outcome" -> JsString(event.outcome)
  )

  def create(): OutcomeRecorder = {
    val id = UUID.randomUUID().toString
    val recorder = new OutcomeRecorder(id)
    registry.put(id, recorder)
    recorder
  }

  private def lookup(id: String): OutcomeRecorder =
    Option(registry.get(id)).getOrElse(throw new IllegalStateException(s"No OutcomeRecorder '$id': it only works on the DirectRunner"))
}
