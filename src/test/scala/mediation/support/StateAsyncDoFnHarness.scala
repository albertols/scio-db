package mediation.support

import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.getIdempotentNotificationKey
import com.db.myproject.mediation.http.StateAndTimerType.{KVInputStringAndBer, KVOutputBerAndHttpResponse}
import com.db.myproject.mediation.http.StateAsyncParDoWithHttpHandler
import org.apache.beam.sdk.options.PipelineOptions
import org.apache.beam.sdk.state.{BagState, ReadableState, Timer}
import org.apache.beam.sdk.transforms.DoFn
import org.apache.beam.sdk.transforms.windowing.{BoundedWindow, GlobalWindow, PaneInfo}
import org.apache.beam.sdk.values.{KV, TupleTag}
import org.joda.time.{Duration, Instant}

import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Drives a [[StateAsyncParDoWithHttpHandler]] by hand, playing the role of the runner: one State and one Timer per key and window, an
 * output that remembers where every element went.
 *
 * Why not just the DirectRunner? Because its bundles hold a single key, so there is never more than one notification in flight, and
 * it decides on its own when a bundle starts and finishes. Here the test does: several keys in the same bundle (what Dataflow does),
 * responses that arrive in any order, a bundle that finishes while a request is still pending...
 *
 * {{{
 *   val harness = new StateAsyncDoFnHarness(handler)
 *   harness.setup()
 *   harness.startBundle()
 *   harness.process(notification)
 *   harness.finishBundle()   // blocks until every response is back
 *   harness.emitted          // what went out, where and when
 *   harness.teardown()
 * }}}
 */
final class StateAsyncDoFnHarness(fn: StateAsyncParDoWithHttpHandler) {
  import StateAsyncDoFnHarness._

  private val states = mutable.Map.empty[(String, BoundedWindow), InMemoryBagState[KVInputStringAndBer]]
  private val timers = mutable.Map.empty[(String, BoundedWindow), RecordingTimer]
  private val out = new ConcurrentLinkedQueue[Emitted]()

  /** Processing time of this pretend runner, the Timers are relative to it. */
  @volatile var processingTime: Instant = new Instant(0)

  /** Everything the DoFn has emitted so far, in order. */
  def emitted: Seq[Emitted] = out.asScala.toList

  /** (idempotent_key, SENT | DUPLICATE | KO) of everything emitted so far. */
  def outcomes: Seq[(String, String)] = emitted.map(e => (e.key, e.outcome))

  def state(key: String, window: BoundedWindow = GlobalWindow.INSTANCE): Seq[KVInputStringAndBer] =
    states.get((key, window)).map(_.elements).getOrElse(Nil)

  /** When the TTL Timer of this key is going to fire, if it is set. */
  def timerTarget(key: String, window: BoundedWindow = GlobalWindow.INSTANCE): Option[Instant] = timers.get((key, window)).flatMap(_.target)

  def setup(): Unit = fn.setup()

  def startBundle(): Unit = fn.startBundle(null)

  /** @ProcessElement, as the runner calls it: once per window of the element. It must come back without waiting for the response. */
  def process(record: MyEventRecord, timestamp: Instant = new Instant(0), window: BoundedWindow = GlobalWindow.INSTANCE): Unit = {
    val key = getIdempotentNotificationKey(record)
    val buffer = states.getOrElseUpdate((key, window), new InMemoryBagState[KVInputStringAndBer])
    val timer = timers.getOrElseUpdate((key, window), new RecordingTimer(() => processingTime))
    fn.processElement(KV.of(key, record), timer, buffer, timestamp, new Receiver(timestamp, window, PROCESS_ELEMENT), window)
  }

  /** @FinishBundle: blocks until every pending response is back. */
  def finishBundle(): Unit = fn.finishBundle(new FinishContext)

  /** Moves the processing time and fires the TTL Timers that are due, as @OnTimer("ttl"). */
  def advanceProcessingTime(duration: Duration): Unit = {
    processingTime = processingTime.plus(duration)
    timers.foreach { case (keyAndWindow, timer) =>
      if (timer.target.exists(target => !target.isAfter(processingTime))) {
        timer.clear()
        fn.onTtl(null, states(keyAndWindow))
      }
    }
  }

  def teardown(): Unit = fn.teardown()

  /** `output` and `outputWithTimestamp` go to the window of the element being processed, exactly as Beam does. */
  private class Receiver(elementTimestamp: Instant, elementWindow: BoundedWindow, during: String)
      extends DoFn.OutputReceiver[KVOutputBerAndHttpResponse] {
    override def output(output: KVOutputBerAndHttpResponse): Unit = out.add(Emitted(output, elementTimestamp, elementWindow, during))

    override def outputWithTimestamp(output: KVOutputBerAndHttpResponse, timestamp: Instant): Unit =
      out.add(Emitted(output, timestamp, elementWindow, during))

    override def outputWindowedValue(
      output: KVOutputBerAndHttpResponse,
      timestamp: Instant,
      windows: java.util.Collection[_ <: BoundedWindow],
      paneInfo: PaneInfo
    ): Unit = windows.asScala.foreach(window => out.add(Emitted(output, timestamp, window, during)))
  }

  private class FinishContext extends fn.FinishBundleContext {
    override def getPipelineOptions: PipelineOptions = null

    override def output(output: KVOutputBerAndHttpResponse, timestamp: Instant, window: BoundedWindow): Unit =
      out.add(Emitted(output, timestamp, window, FINISH_BUNDLE))

    override def output[T](tag: TupleTag[T], output: T, timestamp: Instant, window: BoundedWindow): Unit =
      throw new UnsupportedOperationException("no tagged outputs in this DoFn")
  }
}

object StateAsyncDoFnHarness {
  val PROCESS_ELEMENT = "processElement"
  val FINISH_BUNDLE = "finishBundle"

  /**
   * @param during
   *   PROCESS_ELEMENT if it was flushed while another element was being processed, FINISH_BUNDLE if at the end of the bundle
   */
  final case class Emitted(output: KVOutputBerAndHttpResponse, timestamp: Instant, window: BoundedWindow, during: String) {
    def key: String = getIdempotentNotificationKey(output.getKey)
    def outcome: String = MediationTestKit.outcome(output.getValue)
  }

  final class InMemoryBagState[T] extends BagState[T] {
    private val bag = mutable.ArrayBuffer.empty[T]
    def elements: Seq[T] = bag.toList
    override def add(value: T): Unit = bag += value
    override def read(): java.lang.Iterable[T] = bag.toList.asJava
    override def readLater(): BagState[T] = this
    override def clear(): Unit = bag.clear()
    override def isEmpty: ReadableState[java.lang.Boolean] = new ReadableState[java.lang.Boolean] {
      override def read(): java.lang.Boolean = bag.isEmpty
      override def readLater(): ReadableState[java.lang.Boolean] = this
    }
  }

  /** A processing time Timer that only remembers when it should fire. */
  final class RecordingTimer(now: () => Instant) extends Timer {
    private var offsetDuration: Duration = Duration.ZERO
    @volatile var target: Option[Instant] = None

    override def set(absoluteTime: Instant): Unit = target = Some(absoluteTime)
    override def setRelative(): Unit = target = Some(now().plus(offsetDuration))
    override def clear(): Unit = target = None
    override def offset(offset: Duration): Timer = { offsetDuration = offset; this }
    override def align(period: Duration): Timer = this
    override def withOutputTimestamp(outputTime: Instant): Timer = this
    override def withNoOutputTimestamp(): Timer = this
    override def getCurrentRelativeTime: Instant = now()
  }
}
