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

  /** Kafka always, plus the CSV and HTTP sources when enabled, all through one deduplicator. */
  def sources(config: AppConfig): ZIO[Consumer & Producer & SeenStore, Throwable, Unit] =
    ZIO.scoped:
      Pipeline
        .deduplicator(config)
        .flatMap: dedup =>
          val csv  = if config.csv.enabled then List(CsvSource.run(config, dedup)) else Nil
          val http =
            if config.http.enabled then
              List(
                ZIO.service[Producer].flatMap(p => HttpSource.serve(config, batch => Pipeline.write(config, dedup, batch).provideEnvironment(ZEnvironment(p))))
              )
            else Nil
          ZIO.collectAllParDiscard(NormalizerStream.stream(config, dedup) :: csv ::: http)

  private def service(args: Chunk[String], config: AppConfig): Task[Unit] =
    for
      _ <-
        ZIO.logInfo(s"reading ${config.inputTopic}, writing ${config.outputTopic}, ${config.salesTopic} and ${config.dlqTopic} on ${config.bootstrapServers}")
      // --check validates the configuration and exits (used as the image smoke test)
      _ <- if args.contains("--check") then ZIO.logInfo("configuration ok") else sources(config).provideLayer(layers(config))
    yield ()

  /** `replay ...` runs the dead-letter CLI and exits; anything else runs the service. */
  val run: ZIO[ZIOAppArgs, Any, Unit] =
    for
      args   <- ZIOAppArgs.getArgs
      config <- AppConfig.load
      _      <- if args.headOption.contains("replay") then ReplayCli.run(args.drop(1).toList, config).flatMap(exit(_)) else service(args, config)
    yield ()
