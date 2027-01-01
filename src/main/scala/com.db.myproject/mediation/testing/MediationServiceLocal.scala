package com.db.myproject.mediation.testing

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.getIdempotentNotificationKey
import com.db.myproject.mediation.configs.{absoluteURL, withEndpoint}
import com.db.myproject.mediation.http.StateAsyncParDoWithHttpHandler
import com.db.myproject.mediation.testing.NotificationsMockData.{invalidNotification, mockNotification}
import com.db.myproject.streaming.utils.WindowUtils.Windowing
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.{ContextAndArgs, ScioMetrics}
import org.apache.beam.runners.direct.{DirectOptions, DirectRunner}
import org.apache.beam.sdk.io.GenerateSequence
import org.apache.beam.sdk.metrics.{MetricNameFilter, MetricsFilter}
import org.apache.beam.sdk.options.StreamingOptions
import org.joda.time.Duration
import org.slf4j.{Logger, LoggerFactory}

import java.nio.file.Paths
import scala.collection.JavaConverters._

/**
 * MediationService on a laptop: DirectRunner, no GCP and no internet.
 *
 * {{{
 *   GenerateSequence  ──▶  MediationService.mediate  ──▶  AkkaHttpClient  ──▶  MockNotificationServer
 *   plays PubSub           KO vs OK, State & Timer        real HTTP            plays the endpoint, in this JVM
 * }}}
 *
 * The generator goes round and round over `--unique-keys` idempotent keys, so the same notification comes back every
 * `unique-keys / rate` seconds. Whether it is sent again is up to the State and its TTL. With the defaults:
 *
 * {{{
 *   second      0     3     6     9     12    15    18    21    24
 *   tx-0-1      SENT  dup   dup   dup   SENT  dup   dup   dup   SENT
 *               └── TTL: 10 seconds ──┘ └── TTL: 10 seconds ──┘
 * }}}
 *
 * {{{
 *   sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal"
 *   sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal --window=sliding --http-error-every=4 --invalid-every=7"
 * }}}
 *
 * | argument             | default                              |                                                                     |
 * |:---------------------|:-------------------------------------|:--------------------------------------------------------------------|
 * | `--run-seconds`      | 30                                   | the pipeline is cancelled after this time, 0 to run until Ctrl+C    |
 * | `--rate`             | 1                                    | notifications per second                                            |
 * | `--unique-keys`      | 3                                    | idempotent keys the generator cycles over                           |
 * | `--invalid-every`    | 0 (never)                            | every n-th notification is invalid, it ends up in `--toxic-dir`     |
 * | `--ttl-seconds`      | 10                                   | TTL of the State: `mediation.ttl-time`                              |
 * | `--window`           | global                               | global, fixed or sliding: the State is kept per key and window      |
 * | `--window-seconds`   | 10                                   | size of the fixed or sliding window                                 |
 * | `--slide-seconds`    | 5                                    | a new sliding window starts every...                                |
 * | `--http-latency-ms`  | 100                                  | how long the mock endpoint takes to answer                          |
 * | `--http-error-every` | 0 (never)                            | every n-th request to the mock endpoint gets a 500                  |
 * | `--endpoint`         | the mock endpoint                    | a real one instead, e.g. https://jsonplaceholder.typicode.com/posts |
 * | `--toxic-dir`        | target/mediation-local/toxic/        | where the invalid notifications are written, as avro                |
 * | `--outcomes`         | target/mediation-local/outcomes.json | what became of each notification, as JSON                           |
 *
 * `--env`, `--config-source` and `--config-path` choose the config, as in [[MediationService.main]].
 */
object MediationServiceLocal {
  private val log: Logger = LoggerFactory getLogger getClass.getName
  val METRICS_NAMESPACE = "mediation-local"
  val TOXIC = "TOXIC"

  /**
   * The n-th notification of the local stream.
   *
   * @param uniqueKeys
   *   tx-0-1, tx-1-2... and back to tx-0-1
   * @param invalidEvery
   *   every n-th notification has no ids at all, 0 for never
   */
  def notification(n: Long, uniqueKeys: Int, invalidEvery: Int = 0): MyEventRecord =
    if (invalidEvery > 0 && (n + 1) % invalidEvery == 0) invalidNotification
    else {
      val key = (n % uniqueKeys).toInt
      mockNotification(transactionId = s"tx-$key", customerId = key + 1, eventId = n.toString)
    }

  /**
   * @param errorEvery
   *   every n-th request gets a 500, 0 for never
   */
  def endpointBehaviour(latencyMillis: Long, errorEvery: Int = 0): MockNotificationServer.Behaviour = request =>
    if (errorEvery > 0 && request.sequence % errorEvery == 0) MockNotificationServer.status(500, delayMillis = latencyMillis)(request)
    else MockNotificationServer.created(latencyMillis)(request)

  /**
   * What a run did, read from the counters of the pipeline.
   *
   * @param endpointRequests
   *   HTTP requests received by the mock endpoint (None with `--endpoint`). The ones that were still in flight when the run was
   *   cancelled are here, and in none of the other figures
   */
  final case class Summary(sent: Long, duplicates: Long, ko: Long, toxic: Long, endpointRequests: Option[Int])

  def main(cmdlineArgs: Array[String]): Unit = run(cmdlineArgs)

  /** Builds the pipeline, runs it for `--run-seconds` and cancels it. */
  def run(cmdlineArgs: Array[String]): Summary = {
    val (sc, args) = ContextAndArgs(cmdlineArgs)
    require(
      classOf[DirectRunner].isAssignableFrom(sc.options.getRunner),
      s"MediationServiceLocal is for the DirectRunner: ${sc.options.getRunner.getSimpleName} would not reach an endpoint of this JVM"
    )
    sc.optionsAs[StreamingOptions].setStreaming(true)
    sc.optionsAs[DirectOptions].setBlockOnRun(false) // the stream never ends: it is cancelled below, after --run-seconds

    val runSeconds = args.long("run-seconds", 30)
    val rate = args.long("rate", 1)
    val uniqueKeys = args.int("unique-keys", 3)
    val invalidEvery = args.int("invalid-every", 0)
    val ttlSeconds = args.int("ttl-seconds", 10)
    val toxicDir = args.getOrElse("toxic-dir", "target/mediation-local/toxic/")
    val outcomesPath = Paths.get(args.getOrElse("outcomes", "target/mediation-local/outcomes.json"))
    val windowing = Windowing.parse(
      args.getOrElse("window", "global"),
      Duration.standardSeconds(args.long("window-seconds", 10)),
      Duration.standardSeconds(args.long("slide-seconds", 5))
    )

    val realEndpoint = args.optional("endpoint")
    val mockEndpoint =
      if (realEndpoint.isDefined) None
      else {
        val behaviour = endpointBehaviour(args.long("http-latency-ms", 100), args.int("http-error-every", 0))
        Some(MockNotificationServer.start(behaviour = behaviour))
      }
    try {
      val defaultConfig = MediationService.loadConfig(args)
      val mediationConfig = withEndpoint(
        defaultConfig.copy(mediation = defaultConfig.mediation.copy(ttlTime = ttlSeconds)),
        realEndpoint.orElse(mockEndpoint.map(_.baseUrl + MockNotificationServer.DEFAULT_PATH)).get
      )
      log.info(
        s"endpoint=${absoluteURL(mediationConfig)}, ttl=$ttlSeconds seconds, window=$windowing, " +
          s"$rate notification(s) per second, $uniqueKeys idempotent keys"
      )

      // plays PubSub
      val notifications = sc
        .customInput("Local notifications", GenerateSequence.from(0).withRate(rate, Duration.standardSeconds(1)))
        .map(n => notification(n, uniqueKeys, invalidEvery))

      // the pipeline of MediationService.main, as it is
      val mediated = MediationService.mediate(
        notifications,
        None,
        new StateAsyncParDoWithHttpHandler(mediationConfig, true),
        MediationService.expiringHistoricalTime(mediationConfig),
        windowing
      )

      val recorder = OutcomeRecorder.create()
      recorder.record(mediated.notificationsForAnalytics)
      mediated.notificationsForAnalytics.map { case (response, notification) =>
        val outcome = MediationOutcome.of(response)
        ScioMetrics.counter(METRICS_NAMESPACE, outcome).inc()
        log.info(f">>> $outcome%-9s ${getIdempotentNotificationKey(notification)}")
      }
      mediated.koBers.map { _ =>
        ScioMetrics.counter(METRICS_NAMESPACE, TOXIC).inc()
        log.info(s">>> $TOXIC")
      }
      MediationService.sinkKoBers(mediated.koBers, toxicDir)

      val result = sc.run().pipelineResult
      try
        if (runSeconds > 0) result.waitUntilFinish(Duration.standardSeconds(runSeconds))
        else result.waitUntilFinish()
      finally result.cancel()

      val counters = result
        .metrics()
        .queryMetrics(MetricsFilter.builder().addNameFilter(MetricNameFilter.inNamespace(METRICS_NAMESPACE)).build())
        .getCounters
        .asScala
        .map(counter => counter.getName.getName -> counter.getAttempted.longValue)
        .toMap
        .withDefaultValue(0L)
      val summary = Summary(
        sent = counters(MediationOutcome.SENT),
        duplicates = counters(MediationOutcome.DUPLICATE),
        ko = counters(MediationOutcome.KO),
        toxic = counters(TOXIC),
        endpointRequests = mockEndpoint.map(_.requestCount)
      )
      OutcomeRecorder.writeJson(outcomesPath, ttlSeconds, windowing -> recorder.recorded)
      def line(name: String, count: Long, description: String) = f"  $name%-9s $count%6d   $description"
      val report = Seq(
        "",
        "",
        s"  MediationServiceLocal: window=$windowing, ttl=$ttlSeconds seconds",
        line(MediationOutcome.SENT, summary.sent, "HTTP request, and the endpoint answered"),
        line(MediationOutcome.DUPLICATE, summary.duplicates, "no HTTP request: the idempotent_key was in the State"),
        line(MediationOutcome.KO, summary.ko, "HTTP request, and it failed"),
        line(TOXIC, summary.toxic, s"invalid notifications, never sent. A file per 30 seconds, once they are over, in $toxicDir")
      ) ++ summary.endpointRequests.map(requests =>
        s"  the mock endpoint received $requests HTTP requests (the ones in flight when the run was cancelled are not counted above)"
      ) ++ Seq(s"  each notification, as JSON: $outcomesPath", "")
      log.info(report.mkString("\n"))
      summary
    } finally mockEndpoint.foreach(_.close())
  }
}
