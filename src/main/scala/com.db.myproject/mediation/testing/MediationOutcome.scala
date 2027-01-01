package com.db.myproject.mediation.testing

import com.db.myproject.mediation.notification.model.MyHttpResponse.{NHUBResultEnum, NotificationResponse, SENT_OR_DUPLICATED}

/** What happened to a notification, in one word: easy to assert on in a test, and to follow in the logs of a local run. */
object MediationOutcome {

  /** The request went out and the endpoint answered. */
  val SENT = "SENT"

  /** No HTTP request: the State already had the idempotent_key. */
  val DUPLICATE = "DUPLICATE"

  /** The request went out, or was about to, and failed. */
  val KO = "KO"

  /** No HTTP request: a "historical" notification that went straight into the State. The pipeline emits it as a duplicate. */
  val LOADED = "LOADED"

  /** SENT, DUPLICATE or KO */
  def of(response: NotificationResponse): String =
    if (response == SENT_OR_DUPLICATED) DUPLICATE
    else if (response.body == NHUBResultEnum.NHUB_KO.toString) KO
    else SENT
}
