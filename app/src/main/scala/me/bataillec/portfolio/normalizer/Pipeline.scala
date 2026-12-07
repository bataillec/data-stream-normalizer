package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.*
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.internals.RecordHeader
import zio.*
import zio.kafka.producer.Producer
import zio.kafka.serde.Serde
import zio.metrics.Metric

import java.nio.charset.StandardCharsets

/** One record ready to write. `ack` is whatever the source needs once the write is acknowledged (a Kafka offset, nothing for HTTP...); `dedupKey` names the
  * window the record is deduplicated in (a Kafka partition, a file, ...).
  */
final case class Routed[A](outcome: Outcome, ack: A, dedupKey: String):
  def candidate: Option[Candidate] = outcome match
    case Outcome.Valid(_, event, _) => Some(Candidate(dedupKey, event.eventId))
    case _                          => None

/** The part of the pipeline that does not depend on where records come from: dedup, write to the canonical topic or the DLQ, remember the ids. */
object Pipeline:
  private val records  = Metric.counter("normalizer_records_total").tagged("outcome", "valid")
  private val rejected = Metric.counter("normalizer_records_total").tagged("outcome", "dead_letter")
  private val repeated = Metric.counter("normalizer_records_total").tagged("outcome", "duplicate")

  private def producerRecord(config: AppConfig, outcome: Outcome): ProducerRecord[String, String] = outcome match
    case Outcome.Valid(key, event, trace) =>
      val topic = event match
        case _: UsageEvent => config.outputTopic
        case _: SalesEvent => config.salesTopic
      val rec   = ProducerRecord(topic, key, event.toJson.render)
      trace.foreach(t => rec.headers.add(RecordHeader("traceparent", t.getBytes(StandardCharsets.UTF_8))))
      rec
    case Outcome.Dead(key, letter)        => ProducerRecord(config.dlqTopic, key, letter.toJson.render)

  /** Drops duplicates, writes the rest, remembers the written ids, and returns the acks of the whole batch (duplicates included). */
  def write[A](config: AppConfig, dedup: Deduplicator, batch: Chunk[Routed[A]]): ZIO[Producer, Throwable, Chunk[A]] =
    for
      repeats <- dedup.duplicates(batch.flatMap(_.candidate))
      // `duplicates` indexes the valid records only, so number them the same way
      keep     = batch.foldLeft((0, Chunk.empty[Routed[A]])):
                   case ((n, out), r) =>
                     if r.candidate.isEmpty then (n, out :+ r) else (n + 1, if repeats.contains(n) then out else out :+ r)
      toWrite  = keep._2
      valid    = toWrite.count(_.candidate.isDefined)
      // produceChunk completes when every record is acknowledged by the broker
      _       <- ZIO.serviceWithZIO[Producer](_.produceChunk(toWrite.map(r => producerRecord(config, r.outcome)), Serde.string, Serde.string))
      _       <- dedup.remember(toWrite.flatMap(_.candidate))
      _       <- records.incrementBy(valid) *> rejected.incrementBy(toWrite.size - valid) *> repeated.incrementBy(repeats.size)
      _       <- ZIO.logDebug(s"wrote ${toWrite.size} records ($valid valid), ${repeats.size} duplicates dropped")
    yield batch.map(_.ack)

  /** Builds the deduplicator and keeps the `seen_events` purge running for the lifetime of the scope. */
  def deduplicator(config: AppConfig): ZIO[SeenStore & Scope, Nothing, Deduplicator] =
    for
      store <- ZIO.service[SeenStore]
      d      = config.dedup
      dedup  = Deduplicator(PartitionedBloom(java.time.Duration.ofNanos(d.bucketLength.toNanos), d.expectedInsertions, d.falsePositiveRate), store)
      _     <- purgeLoop(config, store).forkScoped
    yield dedup

  /** Deletes the ids that are older than the retention, so `seen_events` does not grow without bound. */
  private def purgeLoop(config: AppConfig, store: SeenStore): UIO[Unit] =
    val once = Clock.instant
      .flatMap(now => store.purgeBefore(now.minusNanos(config.dedup.retention.toNanos)))
      .flatMap(n => ZIO.logInfo(s"purged $n seen_events rows"))
      .catchAll(e => ZIO.logWarning(s"purging seen_events failed: ${e.getMessage}"))
    once.repeat(Schedule.fixed(config.dedup.purgeInterval)).unit
