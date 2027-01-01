package mediation

import com.db.myproject.mediation.avro.MyEventRecordUtils.{getIdempotentNotificationKey, isBerValid}
import com.db.myproject.mediation.testing.MediationServiceLocal
import com.db.myproject.mediation.testing.MockNotificationServer.ReceivedRequest
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json._

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

/** The local run of TESTING.md: its generator, its mock endpoint and a few real seconds of the pipeline on the DirectRunner. */
class MediationServiceLocalSpec extends AnyFlatSpec with Matchers {

  "The local stream" should "go round and round over its idempotent keys" in {
    val keys = (0L until 7L).map(n => getIdempotentNotificationKey(MediationServiceLocal.notification(n, uniqueKeys = 3)))

    keys shouldBe Seq("tx-0-1", "tx-1-2", "tx-2-3", "tx-0-1", "tx-1-2", "tx-2-3", "tx-0-1")
  }

  it should "slip in an invalid notification every now and then, when asked to" in {
    val valid = (0L until 10L).map(n => isBerValid(MediationServiceLocal.notification(n, uniqueKeys = 3, invalidEvery = 5)))

    valid shouldBe Seq(true, true, true, true, false, true, true, true, true, false)
  }

  "The local endpoint" should "answer with an error to every n-th request, when asked to" in {
    val behaviour = MediationServiceLocal.endpointBehaviour(latencyMillis = 0, errorEvery = 3)
    val body = """{"title":"t","body":"b","userId":1}"""
    def request(sequence: Int) = ReceivedRequest(sequence, "POST", "/posts", Some("application/json"), body)

    (1 to 6).map(sequence => behaviour(request(sequence)).status) shouldBe Seq(201, 201, 500, 201, 201, 500)
  }

  "MediationServiceLocal" should "run the pipeline on the DirectRunner against the local endpoint, and stop" in {
    val dir = Files.createTempDirectory("mediation-local")
    val outcomes = dir.resolve("outcomes.json")

    // 2 idempotent keys, and a TTL that is not over before the run is: 2 HTTP requests, anything else is a duplicate
    val summary = MediationServiceLocal.run(
      Array(
        "--run-seconds=6",
        "--rate=4",
        "--unique-keys=2",
        "--ttl-seconds=600",
        "--http-latency-ms=10",
        s"--toxic-dir=$dir/toxic/",
        s"--outcomes=$outcomes"
      )
    )

    summary.sent shouldBe 2
    summary.endpointRequests shouldBe Some(2)
    summary.duplicates should be > 0L
    summary.ko shouldBe 0
    summary.toxic shouldBe 0
    val written = new String(Files.readAllBytes(outcomes), UTF_8).parseJson.asJsObject
    val JsArray(Vector(run)) = written.fields("runs")
    val JsArray(events) = run.asJsObject.fields("outcomes")
    val sentKeys = events.map(_.asJsObject.fields).filter(_("outcome") == JsString("SENT")).map(_("key"))
    sentKeys should contain theSameElementsAs Seq(JsString("tx-0-1"), JsString("tx-1-2"))
  }
}
