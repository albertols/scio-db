package com.db.myproject.mediation.http.clients

import com.db.myproject.mediation.http.StateAndTimerType

/**
 * "Bring your own HTTP client": implement this trait and hand it to the DoFn through an [[HttpClientFactory]].
 *
 * One instance is shared by every clone of the DoFn living in the same JVM, so implementations must be thread-safe.
 */
trait AbstractHttpClient extends AutoCloseable {
  def sendPushWithFutureResponse(record: StateAndTimerType.OutputBer): StateAndTimerType.FutureKVOutputBerAndHttpResponse

  /** Releases connections, threads... It is called once the last DoFn using this client is torn down. */
  override def close(): Unit = ()
}
