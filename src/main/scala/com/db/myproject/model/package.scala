package com.db.myproject

import io.circe.generic.JsonCodec

package object model {

  case class BusinessEventRecord(
    event: Event,
    eventType: EventType,
    customer: Customer,
    notification: Notification,
    lastTryTimestamp: String,
    userWhiteList: String,
    alertWhiteList: Seq[Int]
  )

  case class Customer(
    id: String,
    fullName: String,
    phoneNumber: String,
    email: String,
    customerDeviceId: String,
    languageCommunication: String
  )

  case class Event(
    id: String,
    transactionId: String,
    db2Timestamp: Int,
    cdcTimestamp: Int,
    btrTimestamp: Int,
    droolsTimestamp: Int,
    orchestratorTimestamp: Int,
    hzTimestamp: String,
    nhubTimestamp: String,
    timestamp: Int,
    accountMovementTimestampEntry: Int,
    schemaVersion: String
  )

  case class EventType(
    family: Int,
    useCase: Int
  )

  case class Notification(
    idNum: Int,
    id: String,
    channel: Int,
    message: String,
    retryMinutes: String,
    retries: String,
    title: String,
    reference: String,
    additionalData: String,
    isPromiscuous: Boolean,
    nhubSuccess: String,
    amount: Double,
    successDescr: String,
    serviceTarget: String,
    extra1: String,
    extra2: String,
    extra3: String,
    extra4: String
  )

  case class MyRtRecord(
    BANK: Int,
    BRANCH: Int,
    ACCOUNT: Long,
    FIELD_04: String,
    FIELD_05: String,
    // FIELD_06: Long,
    FIELD_07: String,
    FIELD_08: Long,
    FIELD_09: Long,
    // FIELD_10: String,
    // FIELD_11: String,
    FIELD_12: String,
    FIELD_13: String,
    // FIELD_14: String,
    // FIELD_15: String,
    // FIELD_16: Long,
    // FIELD_17: String,
    // FIELD_18: String,
    // FIELD_19: String,
    FIELD_20: String,
    FIELD_21: Int,
    FIELD_22: String,
    // FIELD_23: String,
    // FIELD_24: String,
    // FIELD_25: String,
    FIELD_26: Long,
    FIELD_27: Long,
    // FIELD_28: Long,
    // FIELD_29: String,
    // FIELD_30: Long,
    // FIELD_31: Long,
    // FIELD_32: String,
    // FIELD_33: String,
    FIELD_34: String,
    // FIELD_35: String,
    FIELD_36: String,
    // FIELD_37: String,
    CDC_TIMESTAMP: String,
    CDC_OPERATION: String,
    CDC_TABLE: String,
    CDC_BALANCE: AccountBalanceCdc
  )

  @JsonCodec
  case class AccountBalanceCdc(
    long: Int
  )

}
