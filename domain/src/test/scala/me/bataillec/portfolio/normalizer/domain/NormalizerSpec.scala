package me.bataillec.portfolio.normalizer.domain

import java.time.Instant
import java.util.UUID
import org.scalatest.funsuite.AnyFunSuite

class NormalizerSpec extends AnyFunSuite:
  private val config = NormalizerConfig(Set("API_CALLS_MONTHLY", "STORAGE_GB"))
  private val cust   = "0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10"
  private val at     = Instant.parse("2026-11-25T10:00:00Z")
  private val now    = Instant.parse("2026-11-26T00:00:00Z")

  private def usage(event: CanonicalEvent): UsageEvent = event match
    case u: UsageEvent => u
    case other         => fail(other.toString)

  private def ok(payload: String)  = Normalizer.normalize(payload, config).map(usage)
  private def err(payload: String) = Normalizer.normalize(payload, config).left.toOption.map(_.code)

  // The three raw variants the README documents.
  private val variantA =
    s"""{"customer_id":"$cust","feature_key":"API_CALLS_MONTHLY","amount":1200,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"a-1"}"""
  private val variantB =
    s"""{"customerId":"${cust.toUpperCase}","feature":"api-calls-monthly","quantity":"1,200","timestamp":${at.getEpochSecond},"id":"a-1"}"""
  private val variantC = s"""{"Account":"$cust","Metric":"api calls monthly","Value":" 1 200.0 ","time":${at.toEpochMilli}}"""

  test("amounts grouped or padded with Unicode spaces parse"):
    def amountOf(a: String) =
      ok(s"""{"customer_id":"$cust","feature_key":"STORAGE_GB","amount":"$a","ts":0}""").map(_.amount)
    assert(amountOf("1\u202F000") == Right(1000L))
    assert(amountOf("1\u00A0000") == Right(1000L))
    assert(amountOf("1\u2009000") == Right(1000L))
    assert(amountOf("\u00A01 200.0\u202F") == Right(1200L))
    assert(amountOf("1\u200B000").isLeft)

  test("Unicode padding is trimmed on every field"):
    val padded = s"""{"customer_id":"\u00A0$cust\u202F","feature_key":"\u00A0STORAGE_GB\u00A0","amount":1,"ts":"\u202F2026-11-25T10:00:00Z\u00A0"}"""
    assert(ok(padded).isRight)

  test("three messy variants normalize to the same event content"):
    val a = ok(variantA).toOption.get
    val b = ok(variantB).toOption.get
    val c = ok(variantC).toOption.get
    assert(a == b)
    assert(a.customerId == UUID.fromString(cust))
    assert(a.featureKey == "API_CALLS_MONTHLY" && a.amount == 1200 && a.occurredAt == at && a.sourceRecordId == "a-1")
    assert(c.copy(eventId = a.eventId, sourceRecordId = a.sourceRecordId) == a)

  test("a record without an id gets a content hash as source_record_id, and the same id on a replay"):
    val c1 = ok(variantC).toOption.get
    assert(c1.sourceRecordId == EventId.contentHash(c1.customerId, c1.featureKey, c1.amount, c1.occurredAt))
    assert(ok(variantC).toOption.get.eventId == c1.eventId)

  test("canonical JSON has the envelope and payload fields, and no nulls"):
    val json = ok(variantA).toOption.get.toJson.render
    assert(json.startsWith("""{"event_id":""""))
    assert(json.contains(""""event_type":"USAGE_RECORDED""""))
    assert(json.contains(""""producer":"data-stream-normalizer","schema_version":1"""))
    assert(json.contains(""""amount":1200,"source":"KAFKA","source_record_id":"a-1"}"""))
    assert(!json.contains("null"))

  test("the source names the event and gives it its own id for the same record id"):
    val kafka = usage(Normalizer.normalize(variantA, config, Source.Kafka).toOption.get)
    val csv   = usage(Normalizer.normalize(variantA, config, Source.Csv).toOption.get)
    assert(csv.toJson.render.contains(""""source":"CSV""""))
    assert(csv.sourceRecordId == kafka.sourceRecordId && csv.eventId != kafka.eventId)
    assert(csv.eventId == EventId.forRecord("CSV", "a-1"))

  test("timestamp forms: offset, local date-time, seconds and milliseconds"):
    def at(ts: String) = ok(s"""{"customer_id":"$cust","feature_key":"STORAGE_GB","amount":1,"ts":$ts}""").map(_.occurredAt)
    assert(at("\"2026-11-25T11:00:00+01:00\"") == Right(this.at))
    assert(at("\"2026-11-25 10:00:00\"") == Right(this.at))
    assert(at(s"\"${this.at.getEpochSecond}\"") == Right(this.at))
    assert(at("-5").isLeft && at("1.5").isLeft && at("999999999999999").isLeft && at("\"yesterday\"").isLeft)

  test("every failure has a stable code"):
    def p(fields: String) = s"{$fields}"
    val good              = s""""customer_id":"$cust","feature_key":"STORAGE_GB","amount":2,"ts":"2026-11-25T10:00:00Z""""
    assert(err("nope") == Some("NOT_JSON"))
    assert(err("[1]") == Some("NOT_AN_OBJECT"))
    assert(err("\"s\"") == Some("NOT_AN_OBJECT"))
    assert(err(p(good.replace(s""""customer_id":"$cust",""", ""))) == Some("MISSING_FIELD"))
    assert(err(p(good.replace(cust, "1-1-1-1-1"))) == Some("INVALID_CUSTOMER_ID"))
    assert(err(p(good.replace("STORAGE_GB", "CPU_HOURS"))) == Some("UNKNOWN_FEATURE"))
    assert(err(p(good.replace(""""amount":2""", """"amount":0"""))) == Some("INVALID_AMOUNT"))
    assert(err(p(good.replace(""""amount":2""", """"amount":"1.5""""))) == Some("INVALID_AMOUNT"))
    assert(err(p(good.replace(""""amount":2""", """"amount":"abc""""))) == Some("INVALID_AMOUNT"))
    assert(err(p(good.replace(""""amount":2""", """"amount":1e30"""))) == Some("INVALID_AMOUNT"))
    assert(err(p(good.replace("2026-11-25T10:00:00Z", "someday"))) == Some("INVALID_TIMESTAMP"))
    assert(err(p(good.replace(""""amount":2""", """"amount":null"""))) == Some("MISSING_FIELD"))
    assert(Normalizer.normalize("x" * 11, NormalizerConfig(Set.empty, 10)).left.toOption.map(_.code) == Some("PAYLOAD_TOO_LARGE"))

  test("routing: valid records are keyed by customer, invalid ones by source id, with the original payload"):
    val good  = RawRecord("usage.raw.v1", 3, 41L, Some("src-7"), variantA, Some("00-abc-def-01"))
    Normalizer.process(good, config, now) match
      case Outcome.Valid(key, event, trace) => assert(key == cust && usage(event).amount == 1200 && trace.contains("00-abc-def-01"))
      case other                            => fail(other.toString)
    val bad   = RawRecord("usage.raw.v1", 3, 42L, None, "{oops", None)
    Normalizer.process(bad, config, now) match
      case Outcome.Dead(key, letter) =>
        assert(key == "usage.raw.v1-3")
        val json = letter.toJson.render
        assert(
          json.contains(""""error_code":"NOT_JSON"""") && json.contains(""""source_offset":42""") && json.contains(""""payload":"{oops"""") && !json.contains(
            "source_key"
          )
        )
        assert(Json.parse(json).isRight)
      case other                     => fail(other.toString)
    val keyed = Normalizer.process(bad.copy(key = Some("k"), traceparent = Some("t")), config, now)
    assert(keyed.isInstanceOf[Outcome.Dead] && keyed.asInstanceOf[Outcome.Dead].letter.toJson.render.contains(""""source_key":"k","traceparent":"t""""))

  test("a long bad value is clipped in the reason"):
    val reason = Normalizer.normalize(s"""{"customer_id":"${"x" * 500}","feature_key":"STORAGE_GB","amount":1,"ts":0}""", config).left.toOption.get.reason
    assert(reason.length < 200)

  private val header                          = List("Account", "Metric", "Value", "time", "id")
  private def row(line: String, n: Long = 2L) =
    Normalizer.processCsv(RawRecord("csv:usage.csv", 0, n, Some("usage.csv"), line, None, Source.Csv), header, config, at)

  test("a CSV row is normalized with the same aliases as JSON, with source CSV"):
    row(s""""$cust","api calls monthly"," 1,200 ",1764065000,r-1""") match
      case Outcome.Valid(key, e, _) =>
        assert(key == cust && usage(e).amount == 1200 && e.source == Source.Csv && e.sourceRecordId == "r-1")
        assert(e.eventId == EventId.forRecord("CSV", "r-1"))
      case other                    => fail(other.toString)

  test("without an id cell the record id is file:line, so re-dropping the file gives the same event_id"):
    def event(n: Long) = row(s"$cust,storage-gb,5,1764065000,", n) match
      case Outcome.Valid(_, e, _) => e
      case other                  => fail(other.toString)
    assert(event(3).sourceRecordId == "usage.csv:3")
    assert(event(3).eventId == event(3).eventId && event(3).eventId != event(4).eventId)

  test("CSV rows that cannot be used go to the dead letters with the line as payload"):
    def code(line: String) = row(line) match
      case Outcome.Dead(key, l) => assert(key == "usage.csv" && l.raw.payload == line); l.error.code
      case other                => fail(other.toString)
    assert(code("a,b") == "INVALID_CSV")
    assert(code(s"""$cust,"open,5,1764065000,x""") == "INVALID_CSV")
    assert(code(s"$cust,storage-gb,,1764065000,x") == "MISSING_FIELD")
    assert(code(s"nope,storage-gb,5,1764065000,x") == "INVALID_CUSTOMER_ID")
    assert(code(s"$cust,cpu,5,1764065000,x") == "UNKNOWN_FEATURE")
    assert(code("x" * 70000) == "PAYLOAD_TOO_LARGE")
