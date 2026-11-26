package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.*
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.internals.RecordHeader
import zio.*
import zio.kafka.consumer.*
import zio.kafka.producer.Producer
import zio.kafka.serde.Serde
import zio.metrics.Metric
import zio.stream.*

import java.nio.charset.StandardCharsets
import scala.jdk.CollectionConverters.*

/** The pipeline: raw topic -> normalize -> canonical topic or DLQ -> commit offsets. At-least-once. */
object NormalizerStream:
  private val records  = Metric.counter("normalizer_records_total").tagged("outcome", "valid")
  private val rejected = Metric.counter("normalizer_records_total").tagged("outcome", "dead_letter")

  /** One message ready to write, with the offset to commit once the write is acknowledged. */
  private final case class Routed(outcome: Outcome, offset: Offset)

  private def toRaw(r: CommittableRecord[Array[Byte], Array[Byte]]): RawRecord =
    RawRecord(
      topic = r.record.topic,
      partition = r.record.partition,
      offset = r.record.offset,
      key = Option(r.record.key).map(new String(_, StandardCharsets.UTF_8)),
      payload = Option(r.record.value).fold("")(new String(_, StandardCharsets.UTF_8)),
      traceparent = r.record.headers.asScala.find(_.key == "traceparent").flatMap(h => Option(h.value)).map(new String(_, StandardCharsets.UTF_8))
    )

  private def producerRecord(config: AppConfig, outcome: Outcome): ProducerRecord[String, String] = outcome match
    case Outcome.Valid(key, event, trace) =>
      val rec = ProducerRecord(config.outputTopic, key, event.toJson.render)
      trace.foreach(t => rec.headers.add(RecordHeader("traceparent", t.getBytes(StandardCharsets.UTF_8))))
      rec
    case Outcome.Dead(key, letter)        => ProducerRecord(config.dlqTopic, key, letter.toJson.render)

  private def write(config: AppConfig, batch: Chunk[Routed]): ZIO[Producer, Throwable, Chunk[Offset]] =
    val valid = batch.count(_.outcome.isInstanceOf[Outcome.Valid])
    // produceChunk completes when every record is acknowledged by the broker
    ZIO.serviceWithZIO[Producer](_.produceChunk(batch.map(r => producerRecord(config, r.outcome)), Serde.string, Serde.string)) *>
      records.incrementBy(valid) *> rejected.incrementBy(batch.size - valid) *>
      ZIO.logDebug(s"wrote ${batch.size} records ($valid valid)").as(batch.map(_.offset))

  /** Runs until interrupted or until the consumer fails. Offsets are committed only after the records they cover are acknowledged. */
  def run(config: AppConfig): ZIO[Consumer & Producer, Throwable, Unit] =
    ZStream
      .serviceWithStream[Consumer](_.plainStream(Subscription.topics(config.inputTopic), Serde.byteArray, Serde.byteArray))
      .mapZIOPar(config.parallelism): r =>
        Clock.instant.map(now => Routed(Normalizer.process(toRaw(r), config.normalizer, now), r.offset))
      .groupedWithin(config.batchSize, config.batchWindow)
      .mapZIO(write(config, _))
      .flattenChunks
      .aggregateAsync(Consumer.offsetBatches)
      .mapZIO(_.commit)
      .runDrain
