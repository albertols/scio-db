package com.db.myproject.mediation.testing

import com.db.myproject.mediation.avro.MyEventRecordUtils.newEventRecordWithSuccess
import com.db.myproject.mediation.avro._

object NotificationsMockData {

  /**
   * A valid notification that has not been sent yet. Its idempotent_key is s"$transactionId-$customerId".
   *
   * @param customerId
   *   numeric, as it ends up as `userId` in the HTTP request
   */
  def mockNotification(
    transactionId: String,
    customerId: Int,
    eventId: String = "1",
    message: String = "tienes un cargo de 10.0 EUR en tu cuenta *67890. Si quieres puedes pagarlo a plazos."
  ): MyEventRecord = {
    val event = new Event()
    event.setId(eventId)
    event.setTransactionId(transactionId)
    event.setNhubTimestamp(1707680509490L)

    val customer = new Customer()
    customer.setId(customerId.toString)
    customer.setFullName(s"Customer $customerId")

    val notification = new Notification()
    notification.setId("DEBIT_PURCHASE")
    notification.setMessage(message)

    MyEventRecord.newBuilder
      .setEvent(event)
      .setCustomer(customer)
      .setNotification(notification)
      .build
  }

  /** No transactionId, no customer id and no notification id: not valid, so it is a KO (toxic) and it must never be sent. */
  def invalidNotification: MyEventRecord =
    MyEventRecord.newBuilder
      .setEvent(new Event())
      .setCustomer(new Customer())
      .setNotification(new Notification())
      .build

  val not_sent_debit_quique: MyEventRecord = {
    val event = new Event()
    event.setId("11")
    event.setTransactionId("unique_kcop")
    event.setNhubTimestamp(1707680509490L)

    val customer = new Customer()
    customer.setId("1")
    customer.setFullName("Quique Cortés")

    val notification = new Notification()
    notification.setId("DEBIT_PURCHASE")
    notification.setMessage(
      "tienes un cargo de 101.0 EUR en tu cuenta *67890. Si quieres puedes pagarlo a plazos."
    )

    MyEventRecord.newBuilder
      .setEvent(event)
      .setCustomer(customer)
      .setNotification(notification)
      .build
  }

  val not_sent_debit_abuela: MyEventRecord = {
    val event = new Event()
    event.setId("22")
    event.setTransactionId("unique_abu")
    event.setNhubTimestamp(1707680509490L)

    val customer = new Customer()
    customer.setId("2")
    customer.setFullName("Abuela Moreno")

    val notification = new Notification()
    notification.setId("DEBIT_PURCHASE")
    notification.setMessage(
      "tienes un cargo de 80000.0 EUR en tu cuenta *67890. Si quieres puedes pagarlo a plazos."
    )

    MyEventRecord.newBuilder
      .setEvent(event)
      .setCustomer(customer)
      .setNotification(notification)
      .build
  }

  val true_sent_debit_quique: MyEventRecord =
    newEventRecordWithSuccess(not_sent_debit_quique, true, Some("SUCESSFUL PUSH"), Some(0))

}
