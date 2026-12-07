package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.NormalizerConfig
import zio.*
import zio.config.*
import zio.config.magnolia.*
import zio.config.typesafe.*

final case class PostgresConfig(host: String, port: Int, database: String, user: String, password: String, maxConnections: Int)

/** `bucketLength` and the sizing apply per source partition; `retention` should be at least the raw topic retention. */
final case class DedupConfig(bucketLength: Duration, expectedInsertions: Int, falsePositiveRate: Double, retention: Duration, purgeInterval: Duration)

/** The CSV source is off by default. Files appear in `inputDir`, which is polled every `pollInterval`. */
final case class CsvConfig(enabled: Boolean, inputDir: String, pollInterval: Duration)

/** The HTTP source is off by default. `queueCapacity` counts records accepted but not yet written to Kafka; beyond it requests get `503` with `Retry-After`. */
final case class HttpConfig(enabled: Boolean, port: Int, queueCapacity: Int, retryAfter: Duration, maxBodyBytes: Int)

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
    maxPayloadChars: Int,
    postgres: PostgresConfig,
    dedup: DedupConfig,
    csv: CsvConfig,
    http: HttpConfig,
    salesTopic: String = "sales.transaction.v1",
    allowedCurrencies: List[String] = List("EUR", "USD", "GBP")
):
  def normalizer: NormalizerConfig = NormalizerConfig(allowedFeatureKeys.toSet, maxPayloadChars, allowedCurrencies.toSet)

object AppConfig:
  private val descriptor = deriveConfig[AppConfig].mapKey(toKebabCase).nested("normalizer")

  /** `application.conf` from the classpath, with the environment overrides it declares. */
  val load: IO[Config.Error, AppConfig] =
    ConfigProvider.fromResourcePath().load(descriptor)
