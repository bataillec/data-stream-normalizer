package me.bataillec.portfolio.normalizer

import org.scalatest.funsuite.AnyFunSuite
import zio.*

class AppConfigSpec extends AnyFunSuite:
  test("application.conf loads with the documented defaults"):
    val config = Unsafe.unsafe(implicit u => Runtime.default.unsafe.run(AppConfig.load).getOrThrowFiberFailure())
    assert(config.inputTopic == "usage.raw.v1" && config.outputTopic == "usage.recorded.v1" && config.dlqTopic == "normalizer.dlq.v1")
    assert(config.allowedFeatureKeys == List("API_CALLS_MONTHLY", "STORAGE_GB"))
    assert(config.batchWindow == 100.millis && config.parallelism == 4)
    assert(config.normalizer.allowedFeatureKeys == Set("API_CALLS_MONTHLY", "STORAGE_GB"))
