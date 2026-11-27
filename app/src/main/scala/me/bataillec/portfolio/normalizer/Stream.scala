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
import java.time.Duration as JDuration
import scala.jdk.CollectionConverters.*

/** The pipeline: raw topic -> normalize -> canonical topic or DLQ -> commit offsets. At-least-once. */
object NormalizerStream:
  private val records  = Metric.counter("normalizer_records_total").tagged("outcome", "valid")
  private val rejected = Metric.counter("normalizer_records_total").tagged("outcome", "dead_letter")
  private val repeated = Metric.counter("normalizer_records_total").tagged("outcome", "duplicate")

  /** One message ready to write, with the offset to commit once the write is acknowledged. */
  private final case class Routed(outcome: Outcome, offset: Offset, partition: Int):
    def candidate: Option[Candidate] = outcome match
      case Outcome.Valid(_, event, _) => Some(Candidate(partition, event.eventId))
      case _                          => None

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

  /** Drops duplicates, writes the rest, remembers the written ids, and returns the offsets of the whole batch (duplicates included). */
  private def write(config: AppConfig, dedup: Deduplicator, batch: Chunk[Routed]): ZIO[Producer, Throwable, Chunk[Offset]] =
    for
      repeats <- dedup.duplicates(batch.flatMap(_.candidate))
      // `duplicates` indexes the valid records only, so number them the same way
      keep     = batch.foldLeft((0, Chunk.empty[Routed])):
                   case ((n, out), r) =>
                     if r.candidate.isEmpty then (n, out :+ r) else (n + 1, if repeats.contains(n) then out else out :+ r)
      toWrite  = keep._2
      valid    = toWrite.count(_.candidate.isDefined)
      // produceChunk completes when every record is acknowledged by the broker
      _       <- ZIO.serviceWithZIO[Producer](_.produceChunk(toWrite.map(r => producerRecord(config, r.outcome)), Serde.string, Serde.string))
      _       <- dedup.remember(toWrite.flatMap(_.candidate))
      _       <- records.incrementBy(valid) *> rejected.incrementBy(toWrite.size - valid) *> repeated.incrementBy(repeats.size)
      _       <- ZIO.logDebug(s"wrote ${toWrite.size} records ($valid valid), ${repeats.size} duplicates dropped")
    yield batch.map(_.offset)

  /** Runs until interrupted or until the consumer fails. Offsets are committed only after the records they cover are acknowledged. */
  def run(config: AppConfig): ZIO[Consumer & Producer & SeenStore, Throwable, Unit] =
    ZIO.scoped:
      for
        store <- ZIO.service[SeenStore]
        d      = config.dedup
        dedup  = Deduplicator(PartitionedBloom(JDuration.ofNanos(d.bucketLength.toNanos), d.expectedInsertions, d.falsePositiveRate), store)
        _     <- purgeLoop(config, store).forkScoped
        _     <- stream(config, dedup)
      yield ()

  /** Deletes the ids that are older than the retention, so `seen_events` does not grow without bound. */
  private def purgeLoop(config: AppConfig, store: SeenStore): UIO[Unit] =
    val once = Clock.instant
      .flatMap(now => store.purgeBefore(now.minusNanos(config.dedup.retention.toNanos)))
      .flatMap(n => ZIO.logInfo(s"purged $n seen_events rows"))
      .catchAll(e => ZIO.logWarning(s"purging seen_events failed: ${e.getMessage}"))
    once.repeat(Schedule.fixed(config.dedup.purgeInterval)).unit

  private def stream(config: AppConfig, dedup: Deduplicator): ZIO[Consumer & Producer, Throwable, Unit] =
    ZStream
      .serviceWithStream[Consumer](_.plainStream(Subscription.topics(config.inputTopic), Serde.byteArray, Serde.byteArray))
      .mapZIOPar(config.parallelism): r =>
        Clock.instant.map(now => Routed(Normalizer.process(toRaw(r), config.normalizer, now), r.offset, r.partition))
      .groupedWithin(config.batchSize, config.batchWindow)
      .mapZIO(write(config, dedup, _))
      .flattenChunks
      .aggregateAsync(Consumer.offsetBatches)
      .mapZIO(_.commit)
      .runDrain
