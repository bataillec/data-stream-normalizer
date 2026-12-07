package me.bataillec.portfolio.normalizer.domain

import java.time.Instant
import java.util.UUID
import org.scalatest.funsuite.AnyFunSuite

class SalesSpec extends AnyFunSuite:
  private val config = NormalizerConfig(Set("STORAGE_GB"))
  private val cust   = "0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10"
  private val at     = Instant.parse("2026-12-07T10:00:00Z")

  private val good =
    s"""{"record_type":"sale","customer_id":"$cust","amount_minor":4999,"currency":"EUR","occurred_at":"2026-12-07T10:00:00Z","transaction_id":"tx-1"}"""

  private def sale(payload: String): SalesEvent = Normalizer.normalize(payload, config) match
    case Right(s: SalesEvent) => s
    case other                => fail(other.toString)

  private def err(payload: String, source: Source = Source.Kafka) = Normalizer.normalize(payload, config, source).left.toOption.map(_.code)

  test("a sale is normalized to the canonical fields"):
    val s    = sale(good)
    assert(s == SalesEvent(EventId.forSale("KAFKA", "SALE", "tx-1"), at, UUID.fromString(cust), TransactionType.Sale, 4999, "EUR", "tx-1"))
    val json = s.toJson.render
    assert(json.contains(""""event_type":"SALES_TRANSACTION""""))
    assert(json.endsWith(""""transaction_type":"SALE","amount_minor":4999,"currency":"EUR","source":"KAFKA","source_record_id":"tx-1"}"""))

  test("messy variants normalize to the same sale"):
    val messy = s"""{"RecordType":"SALE","Account":"$cust","amountCents":"4,999","ccy":" eur ","ts":${at.getEpochSecond},"txId":"tx-1"}"""
    assert(sale(messy) == sale(good))

  test("a refund keeps a positive amount, and has its own event_id even with the id of the sale"):
    val refund = sale(good.replace(""""record_type":"sale"""", """"record_type":"refund""""))
    assert(refund.transactionType == TransactionType.Refund && refund.amountMinor == 4999)
    assert(refund.eventId != sale(good).eventId)

  test("a sale and a usage record with the same record id have different event_ids"):
    assert(sale(good).eventId != EventId.forRecord("KAFKA", "tx-1"))

  test("record_type usage, null or absent is usage"):
    val usage = s""""customer_id":"$cust","feature_key":"STORAGE_GB","amount":1,"ts":0"""
    List(s"{$usage}", s"""{$usage,"record_type":"Usage"}""", s"""{$usage,"record_type":null}""").foreach: p =>
      assert(Normalizer.normalize(p, config).exists(_.isInstanceOf[UsageEvent]), p)

  test("sales failures have stable codes"):
    assert(err(good.replace(""""record_type":"sale"""", """"record_type":"order"""")) == Some("UNKNOWN_RECORD_TYPE"))
    assert(err(good.replace("EUR", "XXX")) == Some("UNKNOWN_CURRENCY"))
    assert(err(good.replace("4999", "-4999")) == Some("INVALID_AMOUNT"))
    assert(err(good.replace("4999", "49.99")) == Some("INVALID_AMOUNT"))
    // a bare `amount` has no unit, so it is not read as minor units
    assert(err(good.replace("amount_minor", "amount")) == Some("MISSING_FIELD"))
    assert(err(good.replace(""","currency":"EUR"""", "")) == Some("MISSING_FIELD"))
    assert(err(good.replace(""","transaction_id":"tx-1"""", "")) == Some("MISSING_FIELD"))

  test("sales are refused from CSV and HTTP"):
    assert(err(good, Source.Http) == Some("SALES_NOT_ACCEPTED"))
    val header = List("record_type", "customer_id", "amount_minor", "currency", "ts", "id")
    val row    = RawRecord("csv:s.csv", 0, 2, Some("s.csv"), s"sale,$cust,1,EUR,0,tx-1", None, Source.Csv)
    Normalizer.processCsv(row, header, config, at) match
      case Outcome.Dead(_, letter) => assert(letter.error.code == "SALES_NOT_ACCEPTED")
      case other                   => fail(other.toString)
