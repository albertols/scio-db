package mediation.support

import com.db.myproject.mediation.MediationService
import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils.getIdempotentNotificationKey
import com.db.myproject.mediation.configs
import com.db.myproject.mediation.configs.MediationConfig
import com.db.myproject.mediation.http.StateAndTimerType.KVOutputBerAndHttpResponse
import com.db.myproject.mediation.notification.model.MyHttpResponse.NotificationResponse
import com.db.myproject.mediation.testing.MediationOutcome
import com.db.myproject.utils.pureconfig.{PureConfigEnvEnum, PureConfigSourceEnum}

/** Config and assertions shared by the mediation specs. */
object MediationTestKit {

  /** src/test/resources/mediation/test.conf, from the classpath: no matter the working directory of the test */
  val TEST_CONFIG_RESOURCE = "mediation/test.conf"

  /** The request went out and the endpoint answered. */
  val SENT: String = MediationOutcome.SENT

  /** No HTTP request: the State already had the idempotent_key. */
  val DUPLICATE: String = MediationOutcome.DUPLICATE

  /** The request went out, or was about to, and failed. */
  val KO: String = MediationOutcome.KO

  /** test.conf as it is. Its endpoint is unreachable on purpose: a spec either fakes the client or points it to a mock server. */
  def testConfig: MediationConfig =
    MediationService.loadConfig(PureConfigEnvEnum.test, PureConfigSourceEnum.RESOURCES, TEST_CONFIG_RESOURCE)

  def testConfig(ttlSeconds: Int, retryNotifications: Boolean = false): MediationConfig = {
    val config = testConfig
    config.copy(mediation = config.mediation.copy(ttlTime = ttlSeconds, retryNotifications = retryNotifications))
  }

  /**
   * @param baseUrl
   *   scheme://host:port, e.g. MockNotificationServer.baseUrl
   */
  def withEndpoint(config: MediationConfig, baseUrl: String, path: String = "/posts"): MediationConfig =
    configs.withEndpoint(config, baseUrl + path)

  def outcome(response: NotificationResponse): String = MediationOutcome.of(response)

  /** (idempotent_key, SENT | DUPLICATE | KO): what happened to a notification, in a form that is easy to read in an assertion. */
  def keyAndOutcome(kv: KVOutputBerAndHttpResponse): (String, String) = (getIdempotentNotificationKey(kv.getKey), outcome(kv.getValue))

  def keyAndOutcome(analytics: (NotificationResponse, MyEventRecord)): (String, String) =
    (getIdempotentNotificationKey(analytics._2), outcome(analytics._1))
}
