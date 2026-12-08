package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.ReplayCli.Command
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Path

class ReplayCliSpec extends AnyFunSuite:
  test("the commands and their options"):
    val file = Path.of("f")
    assert(ReplayCli.parse(List("export", "f")) == Right(Command.Export(file, None)))
    assert(ReplayCli.parse(List("export", "f", "--code", "NOT_JSON")) == Right(Command.Export(file, Some("NOT_JSON"))))
    assert(ReplayCli.parse(List("send", "f")) == Right(Command.Send(file, dryRun = false)))
    assert(ReplayCli.parse(List("send", "f", "--dry-run")) == Right(Command.Send(file, dryRun = true)))

  test("anything else is the usage message"):
    List(Nil, List("send"), List("export", "f", "--code"), List("send", "f", "--force")).foreach: args =>
      assert(ReplayCli.parse(args) == Left(ReplayCli.Usage))
