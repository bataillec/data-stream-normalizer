package me.bataillec.portfolio.normalizer.domain

import org.scalatest.funsuite.AnyFunSuite

class CsvSpec extends AnyFunSuite:
  test("plain cells, empty cells and a single cell"):
    assert(Csv.parseLine("a,b,c") == Right(List("a", "b", "c")))
    assert(Csv.parseLine("a,,c,") == Right(List("a", "", "c", "")))
    assert(Csv.parseLine("") == Right(List("")))
    assert(Csv.parseLine("solo") == Right(List("solo")))

  test("quoted cells keep commas, spaces and doubled quotes"):
    assert(Csv.parseLine("\"1,200\",x") == Right(List("1,200", "x")))
    assert(Csv.parseLine("\"say \"\"hi\"\"\",\"\"") == Right(List("say \"hi\"", "")))
    assert(Csv.parseLine(" a , b ") == Right(List(" a ", " b ")))

  test("a stray or unterminated quote is an error, not an exception"):
    assert(Csv.parseLine("a\"b,c").isLeft)
    assert(Csv.parseLine("\"open,c").isLeft)
    assert(Csv.parseLine("\"a\"b,c").isLeft)
