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

/** The canonical `usage.recorded.v1` payload (the envelope fields are fixed by the producer). */
final case class UsageEvent(
    eventId: UUID,
    occurredAt: Instant,
    customerId: UUID,
    featureKey: String,
    amount: Long,
    sourceRecordId: String,
    source: Source = Source.Kafka
):
  def toJson: Json =
    import Json.*
    JObj(
      List(
        "event_id"         -> JStr(eventId.toString),
        "event_type"       -> JStr(UsageEvent.EventType),
        "occurred_at"      -> JStr(occurredAt.toString),
        "producer"         -> JStr(UsageEvent.Producer),
        "schema_version"   -> JNum(UsageEvent.SchemaVersion),
        "customer_id"      -> JStr(customerId.toString),
        "feature_key"      -> JStr(featureKey),
        "amount"           -> JNum(amount),
        "source"           -> JStr(source.name),
        "source_record_id" -> JStr(sourceRecordId)
      )
    )

object UsageEvent:
  val EventType     = "USAGE_RECORDED"
  val Producer      = "data-stream-normalizer"
  val SchemaVersion = 1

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
  case Valid(key: String, event: UsageEvent, traceparent: Option[String])
  case Dead(key: String, letter: DeadLetter)
