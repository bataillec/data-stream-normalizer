package me.bataillec.portfolio.normalizer.domain

import java.time.{Duration, Instant}
import java.util.UUID

/** A fixed-size Bloom filter over UUIDs. Not thread safe on its own: `BloomBuckets` serializes access. */
final class UuidBloom(expectedInsertions: Int, falsePositiveRate: Double):
  private val bitCount  =
    math.max(64, math.ceil(-expectedInsertions * math.log(falsePositiveRate) / (math.log(2) * math.log(2))).toLong.min(Int.MaxValue - 64).toInt)
  private val hashCount = math.max(1, math.round(bitCount.toDouble / expectedInsertions * math.log(2)).toInt)
  private val words     = new Array[Long]((bitCount + 63) / 64)

  // Kirsch-Mitzenmacher double hashing. Event ids are UUIDv5 (SHA-1 based), so their halves are already well mixed.
  private def index(id: UUID, i: Int): Int =
    val h1 = id.getMostSignificantBits
    val h2 = id.getLeastSignificantBits | 1L
    (java.lang.Long.remainderUnsigned(h1 + i * h2, bitCount.toLong)).toInt

  def add(id: UUID): Unit =
    var i = 0
    while i < hashCount do
      val b = index(id, i)
      words(b >>> 6) |= 1L << (b & 63)
      i += 1

  def mightContain(id: UUID): Boolean =
    var i = 0
    while i < hashCount do
      val b = index(id, i)
      if (words(b >>> 6) & (1L << (b & 63))) == 0L then return false
      i += 1
    true

/** Two time buckets of Bloom filters: ids are remembered for between one and two bucket lengths.
  *
  * The newest bucket takes the inserts, lookups consult both. Every `bucketLength` the oldest bucket is dropped. A "no" answer is definitive for the ids it
  * still remembers; a "yes" only means "maybe", the caller confirms elsewhere.
  *
  * A filter is empty after a restart (or when a partition is newly assigned), so a "no" would be meaningless: until it has been alive for one bucket length, it
  * answers "maybe" to everything and the caller falls back to the durable store.
  */
final class BloomBuckets(bucketLength: Duration, expectedInsertions: Int, falsePositiveRate: Double):
  private var start: Instant = Instant.MIN
  private var born: Instant  = Instant.MIN
  private var current        = new UuidBloom(expectedInsertions, falsePositiveRate)
  private var previous       = new UuidBloom(expectedInsertions, falsePositiveRate)

  private def rotate(now: Instant): Unit =
    if start == Instant.MIN then
      start = now
      born = now
    else
      val elapsed = Duration.between(start, now).toNanos / bucketLength.toNanos
      if elapsed >= 1 then
        previous = if elapsed == 1 then current else new UuidBloom(expectedInsertions, falsePositiveRate)
        current = new UuidBloom(expectedInsertions, falsePositiveRate)
        start = start.plusNanos(elapsed * bucketLength.toNanos)

  def mightContain(id: UUID, now: Instant): Boolean = synchronized:
    rotate(now)
    Duration.between(born, now).compareTo(bucketLength) < 0 || current.mightContain(id) || previous.mightContain(id)

  def add(ids: Iterable[UUID], now: Instant): Unit = synchronized:
    rotate(now)
    ids.foreach(current.add)

/** One `BloomBuckets` per source partition (a Kafka partition, a file, the HTTP queue), created on first use. */
final class PartitionedBloom(bucketLength: Duration, expectedInsertions: Int, falsePositiveRate: Double):
  private val perPartition = new java.util.concurrent.ConcurrentHashMap[String, BloomBuckets]()

  private def of(partition: String): BloomBuckets =
    perPartition.computeIfAbsent(partition, _ => new BloomBuckets(bucketLength, expectedInsertions, falsePositiveRate))

  def mightContain(partition: String, id: UUID, now: Instant): Boolean = of(partition).mightContain(id, now)

  def add(partition: String, ids: Iterable[UUID], now: Instant): Unit = of(partition).add(ids, now)
