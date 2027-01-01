package com.db.myproject.mediation

import com.db.myproject.mediation.avro.MyEventRecord
import com.db.myproject.mediation.avro.MyEventRecordUtils._
import com.db.myproject.mediation.configs.MediationConfig
import com.db.myproject.mediation.http.{StateAndTimerType, StateAsyncParDoWithHttpHandler}
import com.db.myproject.mediation.notification.model.MyHttpResponse.{NotificationResponse, isSuccessAndFullResultDescr}
import com.db.myproject.streaming.utils.SinkUtils
import com.db.myproject.streaming.utils.WindowUtils.{applyWindowing, toIntervalWindowAndIterable, Windowing}
import com.db.myproject.streaming.utils.dofn.ssl.SslConfig.SslConfigPath
import com.db.myproject.streaming.utils.dofn.ssl.SslConfigHelper
import com.db.myproject.streaming.utils.pubsub.{PubSubConsumer, PubSubProducer}
import com.db.myproject.utils.GCSCommonUtilsInterim
import com.db.myproject.utils.GCSCommonUtilsInterim.areAllFilesWithExtensionInGCS
import com.db.myproject.utils.TimeUtilsInterim.getLastDateDaysFrom
import com.db.myproject.utils.enumeration.EnumUtils
import com.db.myproject.utils.pureconfig.RootPureConfig.{readConfigFromEnv, readConfigFromGcsOrResources}
import com.db.myproject.utils.pureconfig.{PureConfigEnvEnum, PureConfigSourceEnum}
import com.db.myproject.utils.time.TimeUtils.jodaNowGetMillis
import com.google.cloud.storage.StorageOptions
import com.spotify.scio.avro.avroScioContextOps
import com.spotify.scio.coders.kryo.fallback
import com.spotify.scio.pubsub.PubsubIO
import com.spotify.scio.streaming.DISCARDING_FIRED_PANES
import com.spotify.scio.values.{SCollection, SideInput, WindowOptions}
import com.spotify.scio.{Args, ContextAndArgs, ScioContext}
import org.apache.beam.sdk.options.StreamingOptions
import org.apache.beam.sdk.transforms.ParDo
import org.apache.beam.sdk.transforms.windowing.{AfterProcessingTime, Repeatedly, TimestampCombiner}
import org.apache.beam.sdk.values.KV
import org.joda.time.{DateTime, Duration}
import org.slf4j.{Logger, LoggerFactory}
import pureconfig.generic.auto._

import scala.reflect.ClassTag

/**
 * The object keeps no mutable state: the config is resolved in [[main]] (or by whoever builds the pipeline) and handed over explicitly,
 * so that a test, a local run and a Dataflow worker never see a config they did not ask for.
 *
 *   - [[main]]: PubSub and GCS wiring, for Dataflow.
 *   - [[mediate]]: everything between the sources and the sinks, it only needs SCollections (PubSub, TestStream, a local generator...).
 *   - [[com.db.myproject.mediation.testing.MediationServiceLocal]]: the same [[mediate]] with local sources and a mock HTTP endpoint.
 */
object MediationService {
  implicit val ct: ClassTag[MyEventRecord] = ClassTag(classOf[MyEventRecord])
  implicit val configReader = pureconfig.ConfigReader[MediationConfig]
  val INITIAL_LOAD_PREFIX = "INITIAL_LOAD"
  val DEFAULT_CONFIG_PATH = "mediation/application.conf"
  val log: Logger = LoggerFactory getLogger getClass.getName

  /**
   * @param envEnum
   *   root of the config. For `local` and `test` the config is only read from `configPath`, the others look first in GCS
   * @param sourceConfigEnum
   *   RESOURCES (classpath) or FILE
   */
  def loadConfig(
    envEnum: PureConfigEnvEnum.Value,
    sourceConfigEnum: PureConfigSourceEnum.Value = PureConfigSourceEnum.RESOURCES,
    configPath: String = DEFAULT_CONFIG_PATH
  ): MediationConfig = {
    val defaultMediationConfig: MediationConfig = readConfigFromEnv(envEnum, sourceConfigEnum, Some(configPath))
    envEnum match {
      case PureConfigEnvEnum.test | PureConfigEnvEnum.local => defaultMediationConfig
      case _ =>
        readConfigFromGcsOrResources(
          defaultMediationConfig.gcp.project,
          defaultMediationConfig.gcsBucket,
          defaultMediationConfig.mediation.configBlobPath,
          envEnum,
          defaultMediationConfig
        )
    }
  }

  /** --env=local|test|dev|uat|prod, --config-source=RESOURCES|FILE, --config-path=mediation/application.conf */
  def loadConfig(args: Args): MediationConfig = {
    val env = args.getOrElse("env", "local")
    val source = args.getOrElse("config-source", PureConfigSourceEnum.RESOURCES.toString)
    loadConfig(
      EnumUtils.matchEnum(env, PureConfigEnvEnum).getOrElse(throw new IllegalArgumentException(s"Unknown --env=$env")),
      EnumUtils
        .matchEnum(source, PureConfigSourceEnum)
        .getOrElse(throw new IllegalArgumentException(s"Unknown --config-source=$source")),
      args.getOrElse("config-path", DEFAULT_CONFIG_PATH)
    )
  }

  /** "historical" notifications (GCS) are only looked up until this moment, afterwards the State & Timer has already taken over. */
  def expiringHistoricalTime(mediationConfig: MediationConfig): DateTime =
    new DateTime(jodaNowGetMillis).plusSeconds(mediationConfig.mediation.ttlTime)

  def main(cmdlineArgs: Array[String]): Unit = {
    try {
      // 0) Init Context and config
      log.info("Init SCIO Context...")
      val (sc, args) = ContextAndArgs(cmdlineArgs)
      implicit val scioContext: ScioContext = sc
      sc.optionsAs[StreamingOptions].setStreaming(true)
      log.info(s"SCIO argsTap=$args")
      val mediationConfig = loadConfig(args)
      val initialLoad: Boolean = args.getOrElse("initial-load", "false").toBoolean
      val pubsubAvroAnalytics: String =
        args.getOrElse("pubsub-avro-analytics", mediationConfig.mediation.pubsubAvroAnalytics)
      val pubSubAvro: String = args.getOrElse("pubsub-avro", mediationConfig.mediation.pubsubAvro)
      // val streamingWindow: Long = args.getOrElse("stream-window", mediationConfig.mediation.berWindow).toLong
      // val windowType: String = args.getOrElse("window-type", "global")
      log.info(s"mediationConfig=$mediationConfig")

      // STEP 1) Loading "historical" notifications from GCS (result from YOUR_ENDPOINT, e.g: last 7 days)
      val optionalOldBers =
        if (initialLoad)
          getOldAvrosFromGCS(
            s"gs://${mediationConfig.gcsBucket}/${mediationConfig.mediation.gcsHistoricalRelativePath}/",
            mediationConfig.mediation.initialLoadBersDays,
            sc
          )
        else None

      // STEP 2.1) new avro "fresh" notifications
      val avroBers = PubSubConsumer.readGenericAvroScio[MyEventRecord](pubSubAvro, PubsubIO.ReadParam(PubsubIO.Subscription))

      // STEP 2) to 5): KO vs OK, idempotent_key, State & Timer and HTTP Request
      val berKVState = new StateAsyncParDoWithHttpHandler(mediationConfig, true)
      val mediated = mediate(avroBers, optionalOldBers, berKVState, expiringHistoricalTime(mediationConfig))

      // STEP 2.3) KO in GCS
      sinkKoBers(mediated.koBers, s"gs://${mediationConfig.gcsBucket}/toxic/")

      // 6) Sink YOUR_ENDPOINT Notifications in PubSub: for analytics and InitialLoad
      log.info(s"Sinking YOUR_ENDPOINT NOTIFICATION topic=$pubsubAvroAnalytics")
      // PubSubProducer.writeGenericAvroScio[MyEventRecord](mediated.notificationsForAnalytics.values, pubsubAvroAnalytics)

      sc.run()
    } catch {
      case e: Exception =>
        // logged and rethrown: a pipeline that could not be built or run must not look like a successful launch
        log.error("Mediation exception", e)
        throw e
    }
  }

  /**
   * @param koBers
   *   invalid notifications (toxic)
   * @param notificationsForAnalytics
   *   HTTP response, or SENT_OR_DUPLICATED, along with its notification
   */
  final case class MediationOutput(
    koBers: SCollection[MyEventRecord],
    notificationsForAnalytics: SCollection[(NotificationResponse, MyEventRecord)]
  )

  /**
   * The pipeline without its sources and sinks (STEP 2 to 5), that is all that needs to be mocked to run it anywhere.
   *
   * @param avroBers
   *   "fresh" notifications (PubSub in production)
   * @param optionalOldBers
   *   "historical" notifications (GCS in production)
   * @param berKVState
   *   State & Timer + HTTP client
   * @param expiringHistoricalTime
   *   see [[expiringHistoricalTime]]. It is resolved here, while building the pipeline, and it is the same for every worker
   * @param windowing
   *   the State is kept per key and window. Global (plus the TTL Timer) is the one that avoids duplicates, fixed and sliding are there
   *   to try out what happens otherwise
   */
  def mediate(
    avroBers: SCollection[MyEventRecord],
    optionalOldBers: Option[SCollection[MyEventRecord]],
    berKVState: StateAsyncParDoWithHttpHandler,
    expiringHistoricalTime: DateTime,
    windowing: Windowing = Windowing.Global
  ): MediationOutput = {
    // STEP 2) GlobalWindows and idempotent_key for "historical" (GCS) and "new" (PubSub)
    val allDistinctKoAndNotSentBers: (SCollection[MyEventRecord], SCollection[(String, MyEventRecord)]) =
      if (optionalOldBers.isDefined) {
        log.info(s"expiringHistoricalTime=$expiringHistoricalTime")
        val oldGcs = optionalOldBers.get
        oldGcs.count.map(oldGcsCount => log.info(s"oldGcsCount=$oldGcsCount"))
        oldGcs.map { oldBer =>
          log.debug(s"GCS_BER=$oldBer")
        }
        val sideGcs = mapWithIdempotentKeyAndGlobalWindow(
          optionalOldBers.get,
          getIdempotentNotificationKey,
          newBerWithInitalLoadEventId,
          applyDistinctByKey = true
        ).distinctByKey.asMapSingletonSideInput
        // STEP 2.2) duplicate prevention: new (PubSub) vs historical (GCS)
        getNonDuplicatedNotificationPubSubAndGcs(avroBers, sideGcs, expiringHistoricalTime, windowing)
      } else {
        log.info(s"GCS_BER=EMPTY_HISTORICAL")
        val pubSub =
          mapWithIdempotentKeyAndWindow(avroBers, getIdempotentNotificationKey, winOptions = Some(windowOptions), windowing = windowing)
        val okKoBers = okAndKoBers(pubSub.values)
        (okKoBers._1, onlyValidBers(pubSub))
      }
    val koBers = allDistinctKoAndNotSentBers._1
    val okNotSentBers = allDistinctKoAndNotSentBers._2.distinctByKey.map { record =>
      KV.of(record._1, record._2)
    }

    // STEP 3) Apply Key & State => before HttpRequest
    okNotSentBers.count.map(okNotSentBersCount => log.info(s"okNotSentBersCount=$okNotSentBersCount"))
    val notificationsForAnalytics = bersAfterHttpResponse(applyBerKVState(berKVState, okNotSentBers))

    MediationOutput(koBers, notificationsForAnalytics)
  }

  /** STEP 2.3) KO as toxic notifications. `location` is a directory in any Beam FileSystem: gs://bucket/toxic/ or a local path */
  def sinkKoBers(koBers: SCollection[MyEventRecord], location: String) = {
    val windowedKoBers = toIntervalWindowAndIterable[MyEventRecord](30, koBers)
    windowedKoBers.count.map(koBersCount => log.info(s"sinking in GCSkoBers=$koBersCount"))
    SinkUtils.sinkAvroInGCS[MyEventRecord](windowedKoBers, location)
  }

  def windowOptions = com.spotify.scio.values.WindowOptions(
    allowedLateness = Duration.ZERO,
    trigger = Repeatedly.forever(AfterProcessingTime.pastFirstElementInPane()),
    // trigger = Repeatedly.forever(AfterPane.elementCountAtLeast(1)),
    // _.plusDelayOf(Duration.standardSeconds(2),
    accumulationMode = DISCARDING_FIRED_PANES,
    timestampCombiner = TimestampCombiner.LATEST
  )

  /**
   * This is a workaround for avoiding duplicates in fresh data (PubSub) against historical. A potential option is to load historical
   * records from Pubsub, so that KV State and Timer can be applied.
   * @param pubSubFreshData
   * @param historicalSideInputGcs
   * @param expiringHistoricalTime
   *   the SideInput is not looked up after this moment
   * @param windowing
   *   for the fresh data, the SideInput is always in the GlobalWindow
   * @return
   */
  def getNonDuplicatedNotificationPubSubAndGcs(
    pubSubFreshData: SCollection[MyEventRecord],
    historicalSideInputGcs: SideInput[Map[String, MyEventRecord]],
    expiringHistoricalTime: DateTime,
    windowing: Windowing = Windowing.Global
  ): (SCollection[MyEventRecord], SCollection[(String, MyEventRecord)]) = {
    log.info(s"loading historicalSideInputGcs for avoiding duplicates...")
    // only the millis go into the closures below
    val expiringHistoricalMillis = expiringHistoricalTime.getMillis
    def isGcsHistoricalTimeExpired = jodaNowGetMillis > expiringHistoricalMillis
    val pubSubRecords: SCollection[(String, MyEventRecord)] =
      mapWithIdempotentKeyAndWindow(pubSubFreshData, getIdempotentNotificationKey, winOptions = Some(windowOptions), windowing = windowing)
    val okKoBers: (SCollection[MyEventRecord], SCollection[MyEventRecord]) = okAndKoBers(pubSubRecords.values)
    lazy val newBers = {
      lazy val newBerAgainstGcs = onlyValidBers(pubSubRecords)
        .withSideInputs(historicalSideInputGcs)
        .map { (kvBer, sideInputContext) =>
          lazy val (idempotentKey, pubSubBer) = kvBer
          if (!isGcsHistoricalTimeExpired) {
            val gcsBerMap = sideInputContext(historicalSideInputGcs)
            val duplicatedBerFromGcs = gcsBerMap.get(idempotentKey)
            duplicatedBerFromGcs.isEmpty match {
              case false => Left((idempotentKey, duplicatedBerFromGcs.get)) // duplicated
              case true  => Right((idempotentKey, pubSubBer))
            }
          } else Right((idempotentKey, pubSubBer))
        }
        .toSCollection

      lazy val duplicatedBer +: newBer +: Nil = newBerAgainstGcs.partition(
        2,
        { btrOrError =>
          btrOrError match {
            case Left(_)  => 0
            case Right(_) => 1
          }
        }
      )
      lazy val duplicatedBers = duplicatedBer.map(_.left.get).withName("duplicatedBer")
      duplicatedBers.map { old =>
        log.info(
          s"---- isExpired=$isGcsHistoricalTimeExpired? case DUPLICATE: there is ${old._2.getEvent.getId}, idempotent_key=${old._1}, nHubSuccess=${old._2.getNotification.getNhubSuccess}"
        )
      }
      newBer.map(_.right.get).withName("New BERs")
    }
    (okKoBers._1, newBers)
  }

  def mapWithIdempotentKeyAndGlobalWindow(
    windowedAvroBers: SCollection[MyEventRecord],
    transformationForBerKey: MyEventRecord => String,
    transformationForBer: MyEventRecord => MyEventRecord = identity,
    winOptions: Option[WindowOptions] = None,
    applyDistinctByKey: Boolean = false
  ): SCollection[(String, MyEventRecord)] =
    mapWithIdempotentKeyAndWindow(
      windowedAvroBers,
      transformationForBerKey,
      transformationForBer,
      winOptions,
      applyDistinctByKey,
      Windowing.Global
    )

  def mapWithIdempotentKeyAndWindow(
    windowedAvroBers: SCollection[MyEventRecord],
    transformationForBerKey: MyEventRecord => String,
    transformationForBer: MyEventRecord => MyEventRecord = identity,
    winOptions: Option[WindowOptions] = None,
    applyDistinctByKey: Boolean = false,
    windowing: Windowing = Windowing.Global
  ): SCollection[(String, MyEventRecord)] = {
    val result = windowedAvroBers.map(record => (transformationForBerKey(record), record))

    // distinctByKey minimizes duplicates
    val distinctResult = if (applyDistinctByKey) result.distinctByKey else result

    val kvResult = distinctResult
      .map(record =>
        (record._1, transformationForBer(record._2))
      ) // distinct does not work here, due to: ParDo requires its input to use KvCoder in order to use state and timers

    // window for keeping State among elements
    applyWindowing(kvResult, windowing, winOptions)
  }

  /**
   * Only the valid notifications go on to the State & Timer and the HTTP request. The KO ones are for the toxic sink alone: they have
   * no idempotent_key to speak of, and the DoFn cannot deal with their nulls.
   */
  def onlyValidBers(keyedBers: SCollection[(String, MyEventRecord)]): SCollection[(String, MyEventRecord)] =
    keyedBers.filter { case (_, ber) => isBerValid(ber) }

  def okAndKoBers(bers: SCollection[MyEventRecord]): (SCollection[MyEventRecord], SCollection[MyEventRecord]) = {
    val ko +: ok +: Nil = bers
      .map { record =>
        isBerValid(record) match {
          case false => Left(record)
          case true  => Right(record)
        }
      }
      .partition(
        2,
        { avro =>
          avro match {
            case Left(_)  => 0
            case Right(_) => 1
          }
        }
      )
    (ko.map(_.left.get), ok.map(_.right.get))
  }

  def applyBerKVState(
    berKVState: StateAsyncParDoWithHttpHandler,
    windowedBers: SCollection[KV[String, MyEventRecord]]
  ): SCollection[StateAndTimerType.KVOutputBerAndHttpResponse] = windowedBers.applyTransform(ParDo.of(berKVState))

  // STEP 5)
  def bersAfterHttpResponse(httpResponse: SCollection[StateAndTimerType.KVOutputBerAndHttpResponse]): SCollection[(NotificationResponse, MyEventRecord)] =
    httpResponse
      .map { m =>
        val nhubResponse = m.getValue
        log.debug(s"NOTIFICATION_RESPONSE=$nhubResponse")
        val successAndFullDescr = isSuccessAndFullResultDescr(nhubResponse)
        val notificationAnalytics = newEventRecordWithSuccess(m.getKey, successAndFullDescr._1, Some(successAndFullDescr._2), None)
        log.info(s"NOTIFICATION_ANALYTICS=$notificationAnalytics}")
        (nhubResponse, notificationAnalytics)
      }

  def getOldAvrosFromGCS(absoluteAvroPath: String, initialLoadBersDays: Integer, sc: ScioContext) = {
    val dates = getLastDateDaysFrom(initialLoadBersDays)
    dates.map(date => log.info(s"avro_date=$date"))

    val checkAvroPaths = dates.map { relativePath =>
      val fullAbsolutePath = s"$absoluteAvroPath$relativePath/"
      log.info(s"gcsBlobExists() fullAbsolutePath=$fullAbsolutePath")
      (
        fullAbsolutePath,
        GCSCommonUtilsInterim.fileOrDirExists(StorageOptions.getDefaultInstance.getService, fullAbsolutePath)
      )
    }

    val okAvroFullPaths = checkAvroPaths
      .map { avroPath =>
        log.info(s"filtering '${avroPath._2}' gcsBlobExists(): $avroPath")
        avroPath
      }
      .filter(exists => exists._2)

    val okAvroPathsWithAllAvros = okAvroFullPaths.map { okFullPath =>
      val okExtensions =
        areAllFilesWithExtensionInGCS(StorageOptions.getDefaultInstance.getService, okFullPath._1, ".avro")
      log.info(s"okPath, '$okExtensions' Avros in ${okFullPath._1}")
      (okFullPath._1, okExtensions)
    }

    // old avros
    if (okAvroPathsWithAllAvros.size > 0) {
      log.info(s"OK old partitioned avros")
      val indexedSeqOldAvros = okAvroFullPaths.filter(allAvrosInPath => allAvrosInPath._2).map { okPath =>
        sc.avroFile[MyEventRecord](s"${okPath._1}*")
      }
      Some(sc.unionAll(indexedSeqOldAvros))
    } else {
      log.info(s"KO old partitioned avros. Resorting to absolutePath=$absoluteAvroPath")
      val okAvros =
        areAllFilesWithExtensionInGCS(StorageOptions.getDefaultInstance.getService, absoluteAvroPath, ".avro")
      okAvros match {
        case true => Some(sc.avroFile[MyEventRecord](s"$absoluteAvroPath*"))
        case false =>
          log.warn(s"Mediation needs historical BERs (unless first execution)")
          None
      }
    }
  }

  /* SSL config */
  case class MySslConfig(sslConfigPath: SslConfigPath, gcpProject: String) extends SslConfigHelper
}
