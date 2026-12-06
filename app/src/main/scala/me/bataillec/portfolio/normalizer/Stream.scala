package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.*
import zio.*
import zio.kafka.consumer.*
import zio.kafka.producer.Producer
import zio.kafka.serde.Serde
import zio.stream.*

import java.nio.charset.StandardCharsets
import scala.jdk.CollectionConverters.*

/** The Kafka source: raw topic -> normalize -> canonical topic or DLQ -> commit offsets. At-least-once. */
object NormalizerStream:
  private def toRaw(r: CommittableRecord[Array[Byte], Array[Byte]]): RawRecord =
    RawRecord(
      topic = r.record.topic,
      partition = r.record.partition,
      offset = r.record.offset,
      key = Option(r.record.key).map(new String(_, StandardCharsets.UTF_8)),
      payload = Option(r.record.value).fold("")(new String(_, StandardCharsets.UTF_8)),
      traceparent = r.record.headers.asScala.find(_.key == "traceparent").flatMap(h => Option(h.value)).map(new String(_, StandardCharsets.UTF_8))
    )

  /** Runs until interrupted or until the consumer fails. Offsets are committed only after the records they cover are acknowledged. */
  def run(config: AppConfig): ZIO[Consumer & Producer & SeenStore, Throwable, Unit] =
    ZIO.scoped:
      Pipeline.deduplicator(config).flatMap(stream(config, _))

  private def stream(config: AppConfig, dedup: Deduplicator): ZIO[Consumer & Producer, Throwable, Unit] =
    ZStream
      .serviceWithStream[Consumer](_.plainStream(Subscription.topics(config.inputTopic), Serde.byteArray, Serde.byteArray))
      .mapZIOPar(config.parallelism): r =>
        Clock.instant.map(now => Routed(Normalizer.process(toRaw(r), config.normalizer, now), r.offset, s"${r.record.topic}-${r.record.partition}"))
      .groupedWithin(config.batchSize, config.batchWindow)
      .mapZIO(Pipeline.write(config, dedup, _))
      .flattenChunks
      .aggregateAsync(Consumer.offsetBatches)
      .mapZIO(_.commit)
      .runDrain
