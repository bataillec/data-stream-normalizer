package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.NormalizerConfig
import zio.*
import zio.config.*
import zio.config.magnolia.*
import zio.config.typesafe.*

final case class AppConfig(
    bootstrapServers: String,
    groupId: String,
    inputTopic: String,
    outputTopic: String,
    dlqTopic: String,
    parallelism: Int,
    batchSize: Int,
    batchWindow: Duration,
    allowedFeatureKeys: List[String],
    maxPayloadChars: Int
):
  def normalizer: NormalizerConfig = NormalizerConfig(allowedFeatureKeys.toSet, maxPayloadChars)

object AppConfig:
  private val descriptor = deriveConfig[AppConfig].mapKey(toKebabCase).nested("normalizer")

  /** `application.conf` from the classpath, with the environment overrides it declares. */
  val load: IO[Config.Error, AppConfig] =
    ConfigProvider.fromResourcePath().load(descriptor)
