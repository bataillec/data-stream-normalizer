package me.bataillec.portfolio.normalizer.domain

import java.time.{Instant, LocalDateTime, OffsetDateTime, ZoneOffset}
import java.util.{Locale, UUID}
import scala.util.Try

/** Settings the pure logic needs. */
final case class NormalizerConfig(allowedFeatureKeys: Set[String], maxPayloadChars: Int = 65536, allowedCurrencies: Set[String] = Set("EUR", "USD", "GBP"))

/** Turns one messy raw record into a canonical usage or sales event, or a typed error. Nothing here throws. `record_type` (`usage`, `sale` or `refund`) picks
  * which; a record without it is usage.
  */
object Normalizer:
  private val CustomerAliases  = List("customerid", "customer", "customeruuid", "account", "accountid", "custid")
  private val FeatureAliases   = List("featurekey", "feature", "metric", "meter", "featurename")
  private val AmountAliases    = List("amount", "quantity", "qty", "value", "units", "count")
  private val TimestampAliases = List("occurredat", "timestamp", "ts", "time", "eventtime", "date", "createdat")
  private val RecordIdAliases  = List("sourcerecordid", "recordid", "id", "eventid", "uid", "messageid")

  private val RecordTypeAliases    = List("recordtype")
  private val MinorAmountAliases   = List("amountminor", "amountcents", "totalminor", "totalcents")
  private val CurrencyAliases      = List("currency", "currencycode", "ccy")
  private val TransactionIdAliases = "transactionid" :: "txid" :: RecordIdAliases

  /** Separators and padding: ASCII whitespace plus every Unicode space (U+00A0, U+202F, U+2009, ...). */
  private val Spaces        = "[\\p{Z}\\s]"
  private val EdgeSpaces    = s"^$Spaces+|$Spaces+$$"
  private val GroupingChars = s"[,_]|$Spaces"

  private val StrictUuid = "(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}".r

  /** Decide where a raw record goes. */
  def process(raw: RawRecord, config: NormalizerConfig, now: Instant): Outcome =
    normalize(raw.payload, config, raw.source) match
      case Right(event) => Outcome.Valid(event.customerId.toString, event, raw.traceparent)
      case Left(error)  => Outcome.Dead(raw.sourceId, DeadLetter(raw, error, now))

  /** One CSV row: `header` names the columns, `raw.payload` is the line, `raw.offset` its 1-based line number and `raw.topic` the file. Without an id column,
    * the record id is `<file>:<line>`, so dropping the same file again gives the same `event_id`s.
    */
  def processCsv(raw: RawRecord, header: List[String], config: NormalizerConfig, now: Instant): Outcome =
    val result =
      for
        _     <- Either.cond(raw.payload.length <= config.maxPayloadChars, (), NormalizerError.PayloadTooLarge(raw.payload.length, config.maxPayloadChars))
        cells <- Csv.parseLine(raw.payload).left.map(NormalizerError.InvalidCsv(_))
        _     <- Either.cond(cells.size == header.size, (), NormalizerError.InvalidCsv(s"${cells.size} cells, the header has ${header.size}"))
        // an empty cell is an absent field
        fields = header.zip(cells).collect { case (name, cell) if cell.trim.nonEmpty => name -> Json.JStr(cell) }
        event <- route(index(fields), config, raw.source, Some(s"${raw.key.getOrElse(raw.topic)}:${raw.offset}"))
      yield event
    result match
      case Right(event) => Outcome.Valid(event.customerId.toString, event, raw.traceparent)
      case Left(error)  => Outcome.Dead(raw.sourceId, DeadLetter(raw, error, now))

  /** `defaultRecordId` identifies a usage record that has no id of its own; without it, a hash of the content does. */
  def normalize(
      payload: String,
      config: NormalizerConfig,
      source: Source = Source.Kafka,
      defaultRecordId: Option[String] = None
  ): Either[NormalizerError, CanonicalEvent] =
    for
      _      <- Either.cond(payload.length <= config.maxPayloadChars, (), NormalizerError.PayloadTooLarge(payload.length, config.maxPayloadChars))
      json   <- Json.parse(payload).left.map(NormalizerError.NotJson(_))
      fields <- json match
                  case Json.JObj(fs) => Right(index(fs))
                  case _             => Left(NormalizerError.NotAnObject)
      event  <- route(fields, config, source, defaultRecordId)
    yield event

  private def route(
      fields: Map[String, Json],
      config: NormalizerConfig,
      source: Source,
      defaultRecordId: Option[String]
  ): Either[NormalizerError, CanonicalEvent] =
    find(fields, RecordTypeAliases).map(text) match
      case None      => usage(fields, config, source, defaultRecordId)
      case Some(raw) =>
        raw.toLowerCase(Locale.ROOT) match
          case "usage"  => usage(fields, config, source, defaultRecordId)
          case "sale"   => sale(TransactionType.Sale, fields, config, source)
          case "refund" => sale(TransactionType.Refund, fields, config, source)
          case _        => Left(NormalizerError.UnknownRecordType(raw))

  /** A sale must carry its own id: with a content hash, two identical purchases would collapse into one and revenue would be lost. */
  private def sale(
      transactionType: TransactionType,
      fields: Map[String, Json],
      config: NormalizerConfig,
      source: Source
  ): Either[NormalizerError, SalesEvent] =
    for
      _        <- Either.cond(source == Source.Kafka, (), NormalizerError.SalesNotAccepted(source))
      customer <- customerId(fields)
      value    <- positiveInteger(fields, MinorAmountAliases, "amount_minor")
      currency <- currency(fields, config)
      at       <- occurredAt(fields)
      recordId <- find(fields, TransactionIdAliases).map(text).filter(_.nonEmpty).toRight(NormalizerError.MissingField("source_record_id"))
    yield SalesEvent(EventId.forSale(source.name, transactionType.name, recordId), at, customer, transactionType, value, currency, recordId, source)

  private def currency(fields: Map[String, Json], config: NormalizerConfig): Either[NormalizerError, String] =
    required(fields, CurrencyAliases, "currency").flatMap: json =>
      val raw  = text(json)
      val norm = raw.toUpperCase(Locale.ROOT)
      Either.cond(config.allowedCurrencies.contains(norm), norm, NormalizerError.UnknownCurrency(raw))

  /** `defaultRecordId` is used when the record has no id of its own; without it, a hash of the content is used. */
  private def usage(
      fields: Map[String, Json],
      config: NormalizerConfig,
      source: Source,
      defaultRecordId: Option[String]
  ): Either[NormalizerError, UsageEvent] =
    for
      customer <- customerId(fields)
      feature  <- featureKey(fields, config)
      amount   <- positiveInteger(fields, AmountAliases, "amount")
      at       <- occurredAt(fields)
    yield
      val recordId = recordIdOf(fields).orElse(defaultRecordId).getOrElse(EventId.contentHash(customer, feature, amount, at))
      UsageEvent(EventId.forRecord(source.name, recordId), at, customer, feature, amount, recordId, source)

  /** Field names are compared ignoring case, `_`, `-` and spaces; the first occurrence of a name wins. */
  private def index(fields: List[(String, Json)]): Map[String, Json] =
    fields.reverseIterator.map((k, v) => k.toLowerCase.filter(_.isLetterOrDigit) -> v).toMap

  private def find(fields: Map[String, Json], aliases: List[String]): Option[Json] =
    aliases.iterator.flatMap(fields.get).nextOption().filter(_ != Json.JNull)

  private def required(fields: Map[String, Json], aliases: List[String], name: String): Either[NormalizerError, Json] =
    find(fields, aliases).toRight(NormalizerError.MissingField(name))

  private def text(json: Json): String = json match
    case Json.JStr(s)  => s.replaceAll(EdgeSpaces, "")
    case Json.JNum(n)  => n.bigDecimal.toPlainString
    case Json.JBool(b) => b.toString
    case other         => other.render

  private def customerId(fields: Map[String, Json]): Either[NormalizerError, UUID] =
    required(fields, CustomerAliases, "customer_id").flatMap: json =>
      val raw = text(json)
      if StrictUuid.matches(raw) then Right(UUID.fromString(raw)) else Left(NormalizerError.InvalidCustomerId(raw))

  private def featureKey(fields: Map[String, Json], config: NormalizerConfig): Either[NormalizerError, String] =
    required(fields, FeatureAliases, "feature_key").flatMap: json =>
      val raw  = text(json)
      val norm = raw.toUpperCase.replaceAll("[\\s-]+", "_")
      Either.cond(config.allowedFeatureKeys.contains(norm), norm, NormalizerError.UnknownFeature(raw))

  private def positiveInteger(fields: Map[String, Json], aliases: List[String], name: String): Either[NormalizerError, Long] =
    required(fields, aliases, name).flatMap: json =>
      val raw     = text(json)
      val decimal = json match
        case Json.JNum(n) => Some(n)
        case _            => Try(BigDecimal(raw.replaceAll(GroupingChars, ""))).toOption
      decimal
        .filter(d => d.isWhole && d >= 1 && d <= Long.MaxValue)
        .map(_.toLong)
        .toRight(NormalizerError.InvalidAmount(raw))

  private def occurredAt(fields: Map[String, Json]): Either[NormalizerError, Instant] =
    required(fields, TimestampAliases, "occurred_at").flatMap: json =>
      val raw = text(json)
      parseInstant(json, raw).toRight(NormalizerError.InvalidTimestamp(raw))

  private def parseInstant(json: Json, raw: String): Option[Instant] =
    val numeric = json match
      case Json.JNum(n) => Some(n)
      case _            => Try(BigDecimal(raw)).toOption
    numeric match
      case Some(n) => epoch(n)
      case None    =>
        Try(Instant.parse(raw)).toOption
          .orElse(Try(OffsetDateTime.parse(raw).toInstant).toOption)
          .orElse(Try(LocalDateTime.parse(raw.replace(' ', 'T')).toInstant(ZoneOffset.UTC)).toOption)

  /** Epoch seconds below 1e11 (year 5138), epoch milliseconds below 1e14; anything else is not a timestamp. */
  private def epoch(n: BigDecimal): Option[Instant] =
    if n < 0 || !n.isWhole then None
    else if n < BigDecimal(100000000000L) then Some(Instant.ofEpochSecond(n.toLong))
    else if n < BigDecimal(100000000000000L) then Some(Instant.ofEpochMilli(n.toLong))
    else None

  private def recordIdOf(fields: Map[String, Json]): Option[String] =
    find(fields, RecordIdAliases).map(text).filter(_.nonEmpty)
