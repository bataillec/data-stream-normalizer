package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.PartitionedBloom
import org.scalatest.funsuite.AnyFunSuite
import zio.*

import java.time.{Duration as JDuration, Instant}
import java.util.UUID

class DeduplicatorSpec extends AnyFunSuite:
  private def run[A](effect: Task[A]): A = Unsafe.unsafe(implicit u => Runtime.default.unsafe.run(effect).getOrThrowFiberFailure())

  private def id(n: Int)           = UUID.nameUUIDFromBytes(s"e-$n".getBytes)
  private def bloom                = PartitionedBloom(JDuration.ofMinutes(10), 1000, 0.001)
  private def cand(p: Int, n: Int) = Candidate(p.toString, id(n))
  private val failing: SeenStore   = new SeenStore:
    def filterSeen(ids: Chunk[UUID]) = ZIO.fail(RuntimeException("down"))
    def markSeen(ids: Chunk[UUID])   = ZIO.fail(RuntimeException("down"))
    def purgeBefore(cutoff: Instant) = ZIO.fail(RuntimeException("down"))

  test("a new batch has no duplicates; the same events again are all duplicates"):
    val batch = Chunk(cand(0, 1), cand(0, 2), cand(1, 3))
    val seen  = run:
      for
        store <- SeenStore.inMemory
        d      = Deduplicator(bloom, store)
        first <- d.duplicates(batch)
        _     <- d.remember(batch)
        again <- d.duplicates(batch)
      yield (first, again)
    assert(seen == (Set.empty[Int], Set(0, 1, 2)))

  test("a repeat inside one batch is dropped, the first occurrence is kept"):
    val dups = run(SeenStore.inMemory.flatMap(Deduplicator(bloom, _).duplicates(Chunk(cand(0, 1), cand(0, 2), cand(0, 1), cand(0, 1)))))
    assert(dups == Set(2, 3))

  test("after a restart the Bloom filter is empty but the store still knows the ids"):
    val batch = Chunk(cand(0, 1), cand(0, 2))
    val dups  = run:
      for
        store <- SeenStore.inMemory
        _     <- Deduplicator(bloom, store).remember(batch)
        after <- Deduplicator(bloom, store).duplicates(batch) // fresh Bloom, as after a restart
      yield after
    // the new filter is cold, so it asks the store, which knows both ids
    assert(dups == Set(0, 1))

  test("once the filter is warm the store is only asked about ids the Bloom filter may know"):
    val t0    = Instant.parse("2026-11-27T10:00:00Z")
    val asked = run:
      for
        store <- SeenStore.inMemory
        log   <- Ref.make(Vector.empty[Chunk[UUID]])
        clock <- Ref.make(t0)
        spy    = new SeenStore:
                   def filterSeen(ids: Chunk[UUID]) = log.update(_ :+ ids) *> store.filterSeen(ids)
                   def markSeen(ids: Chunk[UUID])   = store.markSeen(ids)
                   def purgeBefore(cutoff: Instant) = store.purgeBefore(cutoff)
        d      = Deduplicator(bloom, spy, clock.get)
        cold  <- d.duplicates(Chunk(cand(0, 1), cand(0, 2))) // cold filter: everything is a "maybe"
        _     <- clock.set(t0.plusSeconds(600))
        _     <- log.set(Vector.empty)
        _     <- d.remember(Chunk(cand(0, 1)))
        warm  <- d.duplicates(Chunk(cand(0, 1), cand(0, 3)))
        l     <- log.get
      yield (cold, warm, l)
    assert(asked == (Set.empty[Int], Set(0), Vector(Chunk(id(1)))))

  test("when the store is down the in-memory tier still works and nothing fails"):
    val d    = Deduplicator(bloom, failing)
    val dups = run:
      for
        _ <- d.remember(Chunk(cand(0, 1)))
        r <- d.duplicates(Chunk(cand(0, 1), cand(0, 2)))
      yield r
    // id 1 is a Bloom "maybe", the lookup fails and degrades to "not seen": accepted duplicate, same event_id downstream
    assert(dups.isEmpty)

  test("in-memory store purges old rows"):
    val purged = run:
      for
        store <- SeenStore.inMemory
        _     <- store.markSeen(Chunk(id(1)))
        n0    <- store.purgeBefore(Instant.EPOCH)
        n1    <- store.purgeBefore(Instant.now.plusSeconds(60))
      yield (n0, n1)
    assert(purged == (0L, 1L))
