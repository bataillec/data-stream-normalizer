package me.bataillec.portfolio.normalizer.domain

import java.time.Instant
import java.util.UUID

/** Where a record entered the service. `name` is the `source` value of the canonical event. */
enum Source(val name: String):
  case Kafka extends Source("KAFKA")
  case Csv   extends Source("CSV")
  case Http  extends Source("HTTP")

/** One message read from the raw topic. `payload` is the value decoded as UTF-8 (empty for a tombstone). */
final case class RawRecord(
    topic: String,
    partition: Int,
    offset: Long,
    key: Option[String],
    payload: String,
    traceparent: Option[String],
    source: Source = Source.Kafka
):
  /** Identifies where the record came from: the message key, or topic-partition when there is none. */
  def sourceId: String = key.getOrElse(s"$topic-$partition")

/** An event for one of the canonical topics (the envelope fields are fixed by the producer). */
sealed trait CanonicalEvent:
  def eventId: UUID
  def occurredAt: Instant
  def customerId: UUID
  def source: Source
  def sourceRecordId: String
  def eventType: String

  /** The fields of this event type, between the customer and the origin of the record. */
  protected def payload: List[(String, Json)]

  def toJson: Json =
    import Json.*
    JObj(
      List(
        "event_id"       -> JStr(eventId.toString),
        "event_type"     -> JStr(eventType),
        "occurred_at"    -> JStr(occurredAt.toString),
        "producer"       -> JStr(CanonicalEvent.Producer),
        "schema_version" -> JNum(CanonicalEvent.SchemaVersion),
        "customer_id"    -> JStr(customerId.toString)
      ) ++ payload ++ List("source" -> JStr(source.name), "source_record_id" -> JStr(sourceRecordId))
    )

object CanonicalEvent:
  val Producer      = "data-stream-normalizer"
  val SchemaVersion = 1

/** The canonical `usage.recorded.v1` event. */
final case class UsageEvent(
    eventId: UUID,
    occurredAt: Instant,
    customerId: UUID,
    featureKey: String,
    amount: Long,
    sourceRecordId: String,
    source: Source = Source.Kafka
) extends CanonicalEvent:
  def eventType: String                       = "USAGE_RECORDED"
  protected def payload: List[(String, Json)] = List("feature_key" -> Json.JStr(featureKey), "amount" -> Json.JNum(amount))

enum TransactionType(val name: String):
  case Sale   extends TransactionType("SALE")
  case Refund extends TransactionType("REFUND")

/** The canonical `sales.transaction.v1` event. `amountMinor` is in the minor unit of `currency` and is positive: a refund is told by its type. */
final case class SalesEvent(
    eventId: UUID,
    occurredAt: Instant,
    customerId: UUID,
    transactionType: TransactionType,
    amountMinor: Long,
    currency: String,
    sourceRecordId: String,
    source: Source = Source.Kafka
) extends CanonicalEvent:
  def eventType: String                       = "SALES_TRANSACTION"
  protected def payload: List[(String, Json)] =
    List("transaction_type" -> Json.JStr(transactionType.name), "amount_minor" -> Json.JNum(amountMinor), "currency" -> Json.JStr(currency))

/** Everything that can make a raw record unusable. The `code` is stable and goes to the dead-letter topic. */
enum NormalizerError(val code: String, val reason: String):
  case PayloadTooLarge(bytes: Int, max: Int) extends NormalizerError("PAYLOAD_TOO_LARGE", s"payload is $bytes characters, the limit is $max")
  case NotJson(detail: String)               extends NormalizerError("NOT_JSON", detail)
  case NotAnObject                           extends NormalizerError("NOT_AN_OBJECT", "the JSON document is not an object")
  case InvalidCsv(detail: String)            extends NormalizerError("INVALID_CSV", detail)
  case MissingField(field: String)           extends NormalizerError("MISSING_FIELD", s"required field '$field' is missing")
  case InvalidCustomerId(raw: String)        extends NormalizerError("INVALID_CUSTOMER_ID", s"customer id '${NormalizerError.clip(raw)}' is not a UUID")
  case UnknownFeature(raw: String)           extends NormalizerError("UNKNOWN_FEATURE", s"feature key '${NormalizerError.clip(raw)}' is not allowed")
  case InvalidAmount(raw: String)            extends NormalizerError("INVALID_AMOUNT", s"amount '${NormalizerError.clip(raw)}' is not an integer >= 1")
  case InvalidTimestamp(raw: String)         extends NormalizerError("INVALID_TIMESTAMP", s"timestamp '${NormalizerError.clip(raw)}' is not understood")
  case UnknownRecordType(raw: String)        extends NormalizerError("UNKNOWN_RECORD_TYPE", s"record type '${NormalizerError.clip(raw)}' is not usage, sale or refund")
  case UnknownCurrency(raw: String)          extends NormalizerError("UNKNOWN_CURRENCY", s"currency '${NormalizerError.clip(raw)}' is not allowed")
  case SalesNotAccepted(source: Source)      extends NormalizerError("SALES_NOT_ACCEPTED", s"sales records are only accepted from Kafka, not from ${source.name}")

object NormalizerError:
  private def clip(s: String): String = if s.length <= 80 then s else s.take(80) + "..."

/** A record that could not be normalized, with enough context to replay it. */
final case class DeadLetter(raw: RawRecord, error: NormalizerError, failedAt: Instant):
  def toJson: Json =
    import Json.*
    JObj(
      List(
        "error_code"       -> JStr(error.code),
        "reason"           -> JStr(error.reason),
        "source_topic"     -> JStr(raw.topic),
        "source_partition" -> JNum(raw.partition),
        "source_offset"    -> JNum(raw.offset),
        "failed_at"        -> JStr(failedAt.toString),
        "payload"          -> JStr(raw.payload)
      ) ++ raw.key.map("source_key" -> JStr(_)) ++ raw.traceparent.map("traceparent" -> JStr(_))
    )

/** What to do with one raw record: publish a canonical event or a dead letter. `key` is the Kafka key to use. */
enum Outcome:
  case Valid(key: String, event: CanonicalEvent, traceparent: Option[String])
  case Dead(key: String, letter: DeadLetter)
