package mediation

import com.db.myproject.mediation.configs.MediationConfig
import com.db.myproject.mediation.http.clients.HttpClientFactory
import com.db.myproject.mediation.http.clients.akka.AkkaHttpClient
import com.db.myproject.mediation.http.clients.zio.ZioHttpClient
import com.db.myproject.mediation.notification.model.MyHttpRequest
import com.db.myproject.mediation.notification.model.MyHttpResponse.NotificationResponse
import com.db.myproject.mediation.testing.MockNotificationServer
import com.db.myproject.mediation.testing.NotificationsMockData.{mockNotification, not_sent_debit_abuela, not_sent_debit_quique}
import mediation.support.MediationTestKit.{testConfig, withEndpoint}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.{Failure, Try}

/**
 * The real [[AkkaHttpClient]] (connection pool, JSON marshalling, timeouts) against a [[MockNotificationServer]] in this JVM: real
 * sockets, but nothing leaves the machine.
 */
class AkkaHttpClientSpec extends AnyFlatSpec with Matchers {
  private val quique = not_sent_debit_quique
  private val patience = 20.seconds

  /** Starts a server and a client that points to it, and closes both when the test is done. */
  private def withServerAndClient(
    behaviour: MockNotificationServer.Behaviour = MockNotificationServer.created(),
    tune: MediationConfig => MediationConfig = identity
  )(test: (MockNotificationServer, AkkaHttpClient) => Any): Unit = {
    val server = MockNotificationServer.start(behaviour = behaviour)
    val client = new AkkaHttpClient(tune(withEndpoint(testConfig, server.baseUrl)))
    try test(server, client)
    finally {
      client.close()
      server.close()
    }
  }

  "AkkaHttpClient" should "POST the notification as JSON and parse the response of the endpoint" in
    withServerAndClient() { (server, client) =>
      val message = "tienes un cargo de 101.0 EUR en tu cuenta *67890. Si quieres puedes pagarlo a plazos."

      val sent = Await.result(client.sendPushWithFutureResponse(quique), patience)

      sent.getValue shouldBe NotificationResponse(MockNotificationServer.FIRST_ID, title = "DEBIT_PURCHASE", body = message, userId = 1)
      server.requests.map(r => (r.method, r.path, r.contentType)) shouldBe Seq(("POST", "/posts", Some("application/json")))
      server.requests.head.notification shouldBe Some(MyHttpRequest.HttpRequest("DEBIT_PURCHASE", message, 1))
    }

  it should "return the notification with the moment the endpoint answered" in withServerAndClient() { (_, client) =>
    val before = System.currentTimeMillis()

    val sent = Await.result(client.sendPushWithFutureResponse(quique), patience).getKey

    sent.getEvent.getTransactionId.toString shouldBe "unique_kcop"
    sent.getCustomer shouldBe quique.getCustomer
    sent.getEvent.getNhubTimestamp.longValue should be >= before
  }

  it should "keep its requests in flight at the same time: 20 slow responses take about as long as one" in
    withServerAndClient(MockNotificationServer.created(delayMillis = 500)) { (server, client) =>
      val notifications = (1 to 20).map(i => mockNotification(s"tx-$i", i))
      val start = System.nanoTime()

      val responses = Await.result(Future.sequence(notifications.map(client.sendPushWithFutureResponse)), patience)

      val elapsed = (System.nanoTime() - start).nanos
      responses.map(_.getValue.userId) should contain theSameElementsAs (1 to 20)
      server.requestCount shouldBe 20
      // one after the other they would be 20 x 500 ms = 10 seconds
      elapsed should be < 5.seconds
    }

  it should "fail the Future when the endpoint answers with an error status" in
    withServerAndClient(MockNotificationServer.status(500)) { (server, client) =>
      val failed = Try(Await.result(client.sendPushWithFutureResponse(quique), patience))

      failed.failed.get.getMessage should include("500")
      server.requestCount shouldBe 1
    }

  it should "keep working after a burst of error responses" in {
    val server = MockNotificationServer.start(behaviour = request =>
      if (request.sequence <= 30) MockNotificationServer.status(503)(request) else MockNotificationServer.created()(request)
    )
    // a tiny pool: it would be exhausted at once if a failed response kept its connection
    val small = withEndpoint(testConfig, server.baseUrl)
    val client = new AkkaHttpClient(
      small.copy(mediation = small.mediation.copy(akka = small.mediation.akka.map(_.copy(maxOpenConnection = 2, maxOpenRequests = 64))))
    )
    try {
      val failures = Await.result(
        Future.sequence((1 to 30).map(_ => client.sendPushWithFutureResponse(quique).transform(Try(_)))),
        patience
      )
      failures.count(_.isFailure) shouldBe 30

      Await.result(client.sendPushWithFutureResponse(quique), patience).getValue.userId shouldBe 1
    } finally {
      client.close()
      server.close()
    }
  }

  it should "fail the Future when the response is not the JSON of a notification" in
    withServerAndClient(MockNotificationServer.status(200, body = """{"unexpected":"json"}""")) { (_, client) =>
      Try(Await.result(client.sendPushWithFutureResponse(quique), patience)) shouldBe a[Failure[_]]
    }

  it should "give up when the endpoint takes longer than akka.completion-timeout" in
    withServerAndClient(
      MockNotificationServer.created(delayMillis = 2500),
      config => config.copy(mediation = config.mediation.copy(akka = config.mediation.akka.map(_.copy(completionTimeout = 1))))
    ) { (_, client) =>
      val start = System.nanoTime()

      val failed = Try(Await.result(client.sendPushWithFutureResponse(quique), patience))

      failed shouldBe a[Failure[_]]
      (System.nanoTime() - start).nanos should be < 2.seconds
    }

  it should "fail the Future when nobody listens on the endpoint" in {
    val server = MockNotificationServer.start()
    val nobodyListens = server.baseUrl
    server.close()
    val client = new AkkaHttpClient(withEndpoint(testConfig, nobodyListens))
    try Try(Await.result(client.sendPushWithFutureResponse(quique), patience)) shouldBe a[Failure[_]]
    finally client.close()
  }

  it should "only know the endpoint of its own config: two clients, two endpoints, same JVM" in {
    val madrid = MockNotificationServer.start()
    val frankfurt = MockNotificationServer.start()
    val madridClient = new AkkaHttpClient(withEndpoint(testConfig, madrid.baseUrl))
    val frankfurtClient = new AkkaHttpClient(withEndpoint(testConfig, frankfurt.baseUrl))
    try {
      Await.result(madridClient.sendPushWithFutureResponse(quique), patience)
      Await.result(frankfurtClient.sendPushWithFutureResponse(not_sent_debit_abuela), patience)

      madrid.requests.flatMap(_.notification).map(_.userId) shouldBe Seq(1)
      frankfurt.requests.flatMap(_.notification).map(_.userId) shouldBe Seq(2)
    } finally {
      madridClient.close()
      frankfurtClient.close()
      madrid.close()
      frankfurt.close()
    }
  }

  it should "not send anything once it is closed" in {
    val server = MockNotificationServer.start()
    val client = new AkkaHttpClient(withEndpoint(testConfig, server.baseUrl))
    try {
      client.close()

      Try(Await.result(client.sendPushWithFutureResponse(quique), patience)) shouldBe a[Failure[_]]
      server.requestCount shouldBe 0
    } finally server.close()
  }

  "HttpClientFactory.fromConfig" should "pick the client of mediation.http-client-type" in {
    def configFor(httpClientType: String) = testConfig.copy(mediation = testConfig.mediation.copy(httpClientType = httpClientType))

    HttpClientFactory.fromConfig(configFor("akka")) shouldBe AkkaHttpClient
    HttpClientFactory.fromConfig(configFor("zio")) shouldBe ZioHttpClient
    an[IllegalArgumentException] should be thrownBy HttpClientFactory.fromConfig(configFor("carrier-pigeon"))
  }
}
