package com.db.myproject.mediation.http.state

import com.spotify.scio.transforms.ScalaFutureHandlers

import java.lang
import scala.collection.JavaConverters._
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Success

/**
 * A [[org.apache.beam.sdk.transforms.DoFn DoFn]] that handles asynchronous requests to an external service that returns
 * Scala [[Future]] s.
 */
abstract class StateScalaAsyncDoFn[I, O, R]
    extends StateBaseAsyncDoFn[I, O, R, Future[O]]
    with ScalaFutureHandlers[O] {

  /**
   * Waits for every future of the bundle, whether it fails or not.
   *
   * [[ScalaFutureHandlers]] stops waiting as soon as one of them fails (it is how `Future.sequence` works). That is fine for Scio's
   * BaseAsyncDoFn, which fails the bundle right after. [[StateBaseAsyncDoFn]] carries on instead, so the bundle would finish while
   * other requests are still in flight, and their responses would never be emitted.
   */
  override def waitForFutures(futures: lang.Iterable[Future[O]]): Unit = {
    implicit val ec: ExecutionContext = StateScalaAsyncDoFn.sameThreadExecutionContext
    val settled = futures.asScala.map(_.transform(Success(_)))
    Await.ready(Future.sequence(settled), Duration.Inf)
    ()
  }
}

object StateScalaAsyncDoFn {

  /** For callbacks that do next to nothing: they run in the thread that completes the Future, without hopping to another pool. */
  val sameThreadExecutionContext: ExecutionContext = new ExecutionContext {
    override def execute(runnable: Runnable): Unit = runnable.run()
    override def reportFailure(cause: Throwable): Unit = ExecutionContext.defaultReporter(cause)
  }
}
