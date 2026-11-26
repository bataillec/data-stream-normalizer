package me.bataillec.portfolio.normalizer.domain

import org.scalatest.funsuite.AnyFunSuite

class JsonSpec extends AnyFunSuite:
  import Json.*

  test("parses scalars, arrays and nested objects"):
    val parsed = Json.parse("""{"a": 1, "b": [true, false, null, "x"], "c": {"d": -2.5e1}}""")
    assert(
      parsed == Right(
        JObj(List("a" -> JNum(1), "b" -> JArr(List(JBool(true), JBool(false), JNull, JStr("x"))), "c" -> JObj(List("d" -> JNum(BigDecimal("-25"))))))
      )
    )

  test("decodes escapes and unicode"):
    assert(Json.parse(""""a\"b\\c\n\té\/"""") == Right(JStr("a\"b\\c\n\té/")))
    assert(Json.parse(""""\b\f\r"""") == Right(JStr("\b\f\r")))

  test("tolerates whitespace around tokens"):
    assert(Json.parse(" \n[ 1 ,\t2 ]\r\n") == Right(JArr(List(JNum(1), JNum(2)))))

  test("renders and re-parses to the same tree"):
    val tree = JObj(List("k\"" -> JStr("line\nbreak \u0001 \\ \"q\" \r \t"), "n" -> JNum(BigDecimal("1e3")), "l" -> JArr(List(JNull, JBool(true)))))
    assert(Json.parse(tree.render) == Right(tree))

  test("rejects malformed documents without throwing"):
    List("", "{", """{"a":}""", "[1,]", "tru", """{"a":1} x""", "01", "\"unterminated", "\"bad\u0001\"").foreach: bad =>
      assert(Json.parse(bad).isLeft, bad)

  test("pathological nesting is a failure, not a crash"):
    val result = Json.parse("[" * 200000)
    assert(result.isLeft)
