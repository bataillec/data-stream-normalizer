package me.bataillec.portfolio.normalizer.domain

import org.scalatest.funsuite.AnyFunSuite

class IngestSpec extends AnyFunSuite:
  test("one object is one record, an array is one record per element"):
    assert(Ingest.payloads("""{"a":1}""") == Right(List("""{"a":1}""")))
    assert(Ingest.payloads(""" [ {"a":1}, {"b":"x"} ] """) == Right(List("""{"a":1}""", """{"b":"x"}""")))
    assert(Ingest.payloads("[]") == Right(Nil))

  test("elements that are not objects are kept, so the normalizer can dead-letter them"):
    assert(Ingest.payloads("""[1,"two",null]""") == Right(List("1", "\"two\"", "null")))

  test("a body that is not JSON is an error"):
    assert(Ingest.payloads("").isLeft)
    assert(Ingest.payloads("{oops").isLeft)
