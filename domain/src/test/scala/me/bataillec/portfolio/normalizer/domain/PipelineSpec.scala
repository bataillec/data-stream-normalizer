package me.bataillec.portfolio.normalizer.domain

import org.scalatest.funsuite.AnyFunSuite

class PipelineSpec extends AnyFunSuite:
  test("the empty pipeline returns its input unchanged"):
    assert(Pipeline.run(List(1, 2, 3)) == List(1, 2, 3))
  test("the empty pipeline accepts no records"):
    assert(Pipeline.run(List.empty[Int]).isEmpty)
