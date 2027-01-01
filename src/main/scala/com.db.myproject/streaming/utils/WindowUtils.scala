package com.db.myproject.streaming.utils

import com.spotify.scio.values.{SCollection, WindowOptions}
import org.apache.beam.sdk.transforms.windowing.{AfterWatermark, IntervalWindow}
import org.apache.beam.sdk.values.WindowingStrategy.AccumulationMode
import org.joda.time.Duration

object WindowUtils {

  /**
   * Group messages in windows using Beam.
   *
   * @param ps
   * SCollection of messages to be grouped in windows
   * @return
   * SCollection of tuples, with the window and an iterable over the messages
   */
  def toIntervalWindow[T](windowSize: Long, ps: SCollection[T]): SCollection[(IntervalWindow, Iterable[T])] =
    ps
      .withFixedWindows(org.joda.time.Duration.standardSeconds(windowSize), options = onePanePerWindow)
      .withWindow[IntervalWindow]
      .swap
      .groupByKey

  /**
   * Each window comes out once, with all its messages, when the watermark passes its end.
   *
   * Without it the window keeps the trigger that `ps` had upstream. With one that fires again and again, a window comes out in
   * several panes, the last one empty: whoever writes a file per window (see SinkUtils.sinkAvroInGCS) overwrites it every time, and
   * leaves it empty in the end.
   */
  private def onePanePerWindow: WindowOptions = WindowOptions(
    trigger = AfterWatermark.pastEndOfWindow(),
    accumulationMode = AccumulationMode.DISCARDING_FIRED_PANES,
    allowedLateness = Duration.ZERO
  )

  def toIntervalWindowAndIterable[T](windowSize: Long, messages: SCollection[T]): SCollection[(IntervalWindow, Iterable[T])] = {
    val groups: SCollection[(IntervalWindow, Iterable[T])] =
      messages.transform("Windowing BTRSink")(WindowUtils.toIntervalWindow(windowSize, _))
    groups
  }

  /**
   *
   * @param prefixName, param for withName
   * @param windowType, fixed ot global
   * @param in, the SCollection to be windowed
   * @param duration, only for fixed
   * @param winOptions
   * @tparam T, generic class type
   * @return the Windowed SCollection[T]
   */
  def applyFixedOrGlobalToSCollection[T](
                                   prefixName: String,
                                   windowType: String,
                                   in: SCollection[T],
                                   duration: org.joda.time.Duration = Duration.standardSeconds(10),
                                   winOptions: Option[WindowOptions] = None
                                 ): SCollection[T] =
    if ("fixed".equals(windowType)) winOptions match {
      case Some(opt) => in.withFixedWindows(duration, options = opt).withName(s"$prefixName Fixed Window(options)")
      case None => in.withFixedWindows(duration).withName(s"$prefixName Fixed Window")
    }
    else
      winOptions match {
        case Some(opt) => in.withGlobalWindow(options = opt).withName(s"$prefixName Global Window(options)")
        case None => in
      }

  /** Window strategies that can be applied before a State & Timer ParDo (whose state is kept per key AND window). */
  sealed trait Windowing extends Serializable

  object Windowing {
    case object Global extends Windowing
    final case class Fixed(size: Duration) extends Windowing
    final case class Sliding(size: Duration, period: Duration) extends Windowing

    /**
     * @param windowType
     *   global, fixed or sliding
     * @param size
     *   only for fixed and sliding
     * @param period
     *   only for sliding: a new window starts every period
     */
    def parse(windowType: String, size: Duration, period: Duration): Windowing = windowType.toLowerCase match {
      case "global"  => Global
      case "fixed"   => Fixed(size)
      case "sliding" => Sliding(size, period)
      case other     => throw new IllegalArgumentException(s"Unknown window type '$other', use global, fixed or sliding")
    }
  }

  def applyWindowing[T](in: SCollection[T], windowing: Windowing, winOptions: Option[WindowOptions] = None): SCollection[T] = {
    val options = winOptions.getOrElse(WindowOptions())
    windowing match {
      case Windowing.Global                => in.withGlobalWindow(options)
      case Windowing.Fixed(size)           => in.withFixedWindows(size, options = options)
      case Windowing.Sliding(size, period) => in.withSlidingWindows(size, period, options = options)
    }
  }
}
