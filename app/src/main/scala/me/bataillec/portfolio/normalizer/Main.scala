package me.bataillec.portfolio.normalizer

import zio.*
import zio.kafka.consumer.{Consumer, ConsumerSettings}
import zio.kafka.producer.{Producer, ProducerSettings}

object Main extends ZIOAppDefault:
  override val bootstrap: ZLayer[ZIOAppArgs, Any, Any] =
    Runtime.removeDefaultLoggers >>> Runtime.addLogger(ZLogger.default.map(println).filterLogLevel(_ >= LogLevel.Info))

  def layers(config: AppConfig): ZLayer[Any, Throwable, Consumer & Producer & SeenStore] =
    val consumer = ConsumerSettings(config.bootstrapServers.split(',').toList)
      .withGroupId(config.groupId)
      .withOffsetRetrieval(Consumer.OffsetRetrieval.Auto(Consumer.AutoOffsetStrategy.Earliest))
    val producer = ProducerSettings(config.bootstrapServers.split(',').toList)
    ZLayer.make[Consumer & Producer & SeenStore](
      ZLayer.succeed(consumer) >>> Consumer.live,
      ZLayer.succeed(producer) >>> Producer.live,
      ZLayer.succeed(config.postgres) >>> SeenStore.postgres
    )

  val run: ZIO[ZIOAppArgs, Any, Unit] =
    for
      args   <- ZIOAppArgs.getArgs
      config <- AppConfig.load
      _      <- ZIO.logInfo(s"reading ${config.inputTopic}, writing ${config.outputTopic} and ${config.dlqTopic} on ${config.bootstrapServers}")
      // --check validates the configuration and exits (used as the image smoke test)
      _      <- if args.contains("--check") then ZIO.logInfo("configuration ok") else NormalizerStream.run(config).provideLayer(layers(config))
    yield ()
