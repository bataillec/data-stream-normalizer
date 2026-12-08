package me.bataillec.portfolio.normalizer.domain

import org.scalatest.EitherValues.*
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant

class ReplaySpec extends AnyFunSuite:
  private val config   = NormalizerConfig(Set("STORAGE_GB"))
  private val customer = "0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10"
  private val good     = s"""{"customer_id":"$customer","feature_key":"STORAGE_GB","amount":5,"ts":0,"id":"r-1"}"""
  private val noId     = s"""{"customer_id":"$customer","feature_key":"STORAGE_GB","amount":5,"ts":0}"""

  private def letter(payload: String, key: Option[String] = Some("src"), topic: String = "usage.raw.v1", trace: Option[String] = None) =
    DeadLetter(RawRecord(topic, 2, 7, key, payload, trace), NormalizerError.NotAnObject, Instant.EPOCH).toJson.render

  private def exported(deadLetter: String): String = Replay.exportLine(deadLetter).value._2

  private def idOf(message: Replay.Message): String = Normalizer.normalize(message.payload, config).value.sourceRecordId

  test("an object payload is exported as an object, anything else stays a string"):
    val (code, line) = Replay.exportLine(letter(good)).value
    assert(code == "NOT_AN_OBJECT")
    assert(line.contains(s""""payload":$good"""))
    assert(exported(letter("oops {")).contains(""""payload":"oops {""""))
    assert(exported(letter("[1]")).contains(""""payload":"[1]""""))

  test("something that is not a dead letter is not exported"):
    assert(Replay.exportLine("nope").isLeft)
    assert(Replay.exportLine("[]").isLeft)
    assert(Replay.exportLine("{}").isLeft)

  test("a fixed record is sent with its source key and traceparent"):
    val line = exported(letter(good, trace = Some("00-abc-def-01")))
    assert(Replay.prepare(line, config).value == Replay.Message("src", good, Some("00-abc-def-01")))

  test("a payload edited as a string is sent as written"):
    val line = Json.JObj(List("payload" -> Json.JStr(good), "source_topic" -> Json.JStr("t"), "source_key" -> Json.JStr("k"))).render
    assert(Replay.prepare(line, config).value.payload == good)

  test("without a source key the origin topic and partition are the key"):
    assert(Replay.prepare(exported(letter(good, key = None)), config).value.key == "usage.raw.v1-2")

  test("a record that would be rejected again is refused with its error code"):
    assert(Replay.prepare(exported(letter("still not json")), config).left.value.startsWith("NOT_JSON"))
    assert(Replay.prepare(exported(letter(good.replace("STORAGE_GB", "CPU"))), config).left.value.startsWith("UNKNOWN_FEATURE"))

  test("a line without the needed fields is refused"):
    assert(Replay.prepare("nope", config).isLeft)
    assert(Replay.prepare("{}", config).left.value == "no payload")
    assert(Replay.prepare("""{"payload":{}}""", config).left.value == "no source_topic")
    assert(Replay.prepare("""{"payload":{},"source_topic":"t"}""", config).left.value == "no source_key and no source_partition")

  test("a CSV row without an id keeps its file and line as record id"):
    val message = Replay.prepare(exported(letter(noId, key = Some("a.csv"), topic = "csv:a.csv")), config).value
    assert(idOf(message) == "a.csv:7")

  test("a CSV record with its own id, and a record from elsewhere, are not touched"):
    assert(Replay.prepare(exported(letter(good, key = Some("a.csv"), topic = "csv:a.csv")), config).value.payload == good)
    assert(Replay.prepare(exported(letter(noId)), config).value.payload == noId)

  test("a CSV sale gets no id made up for it"):
    val sale = s"""{"record_type":"sale","customer_id":"$customer","amount_minor":100,"currency":"EUR","ts":0}"""
    assert(Replay.prepare(exported(letter(sale, key = Some("a.csv"), topic = "csv:a.csv")), config).left.value.startsWith("MISSING_FIELD"))
