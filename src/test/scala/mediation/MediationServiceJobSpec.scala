package mediation

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.testing.MockNotificationServer
import com.db.myproject.mediation.testing.NotificationsMockData.{not_sent_debit_abuela, not_sent_debit_quique}
import com.db.myproject.utils.pureconfig.PureConfigEnvEnum
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.pubsub.PubsubIO
import com.spotify.scio.testing.{testStreamOf, JobTest, PipelineSpec}
import org.joda.time.{Duration, Instant}

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

/**
 * MediationService.main from end to end, as it is launched on Dataflow, with its two borders replaced:
 *   - the PubSub subscription is a `TestStream`, thanks to Scio's JobTest
 *   - the endpoint is a [[MockNotificationServer]], reached by the real AkkaHttpClient
 *
 * What is asserted is what the endpoint has received, which is what the pipeline is for.
 */
class MediationServiceJobSpec extends PipelineSpec {
  private val subscription = "projects/mypro/subscriptions/mysub"
  private val aSecond = Duration.standardSeconds(1)

  /** test.conf with its endpoint pointing to the mock server, as a file for --config-path */
  private def configFor(server: MockNotificationServer): Path = {
    val conf = Files.createTempFile("mediation-job-spec", ".conf")
    conf.toFile.deleteOnExit()
    Files.write(
      conf,
      s"""include classpath("mediation/test.conf")
         |test.mediation.endpoint.url = "${server.host}:${server.port}"
         |""".stripMargin.getBytes(UTF_8)
    )
  }

  "MediationService.main" should "send every notification of the subscription to the endpoint, once" in {
    val server = MockNotificationServer.start()
    val pubSub = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(new Instant(0))
      .addElements(not_sent_debit_quique, not_sent_debit_abuela, not_sent_debit_quique)
      .advanceProcessingTime(aSecond)
      .addElements(not_sent_debit_quique)
      .advanceProcessingTime(aSecond)
      .addElements(not_sent_debit_abuela)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    try {
      JobTest[MediationService.type]
        .args("--env=test", "--config-source=FILE", s"--config-path=${configFor(server)}", s"--pubsub-avro=$subscription")
        .inputStream(PubsubIO.avro[MyEventRecord](subscription), pubSub)
        .run()

      // 5 notifications in PubSub, 2 idempotent_keys, 2 HTTP requests
      server.requests.flatMap(_.notification).map(n => (n.title, n.userId)) should contain theSameElementsAs Seq(
        ("DEBIT_PURCHASE", 1),
        ("DEBIT_PURCHASE", 2)
      )
    } finally server.close()
  }

  it should "send a notification again when it comes back after its TTL" in {
    val server = MockNotificationServer.start()
    val testConf = MediationService.loadConfig(PureConfigEnvEnum.test, configPath = "mediation/test.conf")
    val ttl = Duration.standardSeconds(testConf.mediation.ttlTime)
    val pubSub = testStreamOf[MyEventRecord]
      .advanceWatermarkTo(new Instant(0))
      .addElements(not_sent_debit_quique)
      .advanceProcessingTime(aSecond)
      .advanceProcessingTime(ttl.plus(aSecond))
      .addElements(not_sent_debit_quique)
      .advanceProcessingTime(aSecond)
      .advanceWatermarkToInfinity

    try {
      JobTest[MediationService.type]
        .args("--env=test", "--config-source=FILE", s"--config-path=${configFor(server)}", s"--pubsub-avro=$subscription")
        .inputStream(PubsubIO.avro[MyEventRecord](subscription), pubSub)
        .run()

      server.requests.flatMap(_.notification).map(_.userId) shouldBe Seq(1, 1)
    } finally server.close()
  }

  it should "fail when the pipeline cannot be built, instead of logging the error and ending as if nothing had happened" in {
    an[IllegalArgumentException] should be thrownBy MediationService.main(Array("--env=no-such-env"))
  }
}
