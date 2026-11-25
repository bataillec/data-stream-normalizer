package me.bataillec.portfolio.normalizer.domain

/** Placeholder for M0: the empty pipeline passes every record through unchanged. Replaced by the real stages in M1. */
object Pipeline:
  def run[A](records: List[A]): List[A] = records
