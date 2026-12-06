package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.PartitionedBloom
import zio.*

import java.util.UUID

/** One candidate event in a batch: where it came from and its id. */
final case class Candidate(partition: String, eventId: UUID)

/** Two-tier duplicate detection. The in-memory Bloom filters answer "never seen" for most records; only "maybe" goes to the `SeenStore`.
  *
  * Ids are remembered only after the events were written (`remember`), so a crash in between replays the records instead of losing them. When the store fails,
  * the pipeline carries on with the in-memory tier alone: the worst case is a duplicate downstream, which consumers already tolerate because ids are stable.
  */
final class Deduplicator(bloom: PartitionedBloom, store: SeenStore, now: UIO[java.time.Instant] = Clock.instant):
  private val storeFailures = zio.metrics.Metric.counter("normalizer_seen_store_failures_total")

  private def degraded[A](what: String, fallback: A)(effect: Task[A]): UIO[A] =
    effect.catchAll(e => ZIO.logWarning(s"seen store $what failed, continuing without it: ${e.getMessage}") *> storeFailures.increment.as(fallback))

  /** Positions (in `batch`) of the events that were already seen, or that repeat an earlier event of the same batch. */
  def duplicates(batch: Chunk[Candidate]): UIO[Set[Int]] =
    now.flatMap: now =>
      val indexed                  = batch.zipWithIndex
      val (fresh, repeatedInBatch) = indexed.foldLeft((Map.empty[UUID, Int], Set.empty[Int])):
        case ((firsts, repeats), (c, i)) => if firsts.contains(c.eventId) then (firsts, repeats + i) else (firsts.updated(c.eventId, i), repeats)
      val maybe                    = indexed.filter((c, i) => fresh.get(c.eventId).contains(i) && bloom.mightContain(c.partition, c.eventId, now))
      val lookup                   = if maybe.isEmpty then ZIO.succeed(Set.empty[UUID]) else degraded("lookup", Set.empty[UUID])(store.filterSeen(maybe.map(_._1.eventId)))
      lookup.map: inStore =>
        repeatedInBatch ++ maybe.collect { case (c, i) if inStore.contains(c.eventId) => i }

  /** Call once the events are acknowledged by Kafka. */
  def remember(batch: Chunk[Candidate]): UIO[Unit] =
    now.flatMap: now =>
      ZIO.succeed(batch.toList.groupBy(_.partition).foreach((p, cs) => bloom.add(p, cs.map(_.eventId), now))) *>
        degraded("write", ())(store.markSeen(batch.map(_.eventId).distinct))
