package me.bataillec.portfolio.normalizer.domain

import org.scalatest.funsuite.AnyFunSuite

import java.time.{Duration, Instant}
import java.util.UUID

class BloomBucketsSpec extends AnyFunSuite:
  private val t0     = Instant.parse("2026-11-27T10:00:00Z")
  private val bucket = Duration.ofMinutes(10)

  private def ids(n: Int, seed: Int = 1): Vector[UUID] =
    Vector.tabulate(n)(i => UUID.nameUUIDFromBytes(s"id-$seed-$i".getBytes))

  private val warm = t0.plus(bucket)

  test("an added id is remembered, an unknown one is not"):
    val b         = new BloomBuckets(bucket, 1000, 0.001)
    val Seq(a, c) = ids(2)
    b.mightContain(a, t0) // starts the clock
    b.add(Seq(a), warm)
    assert(b.mightContain(a, warm))
    assert(!b.mightContain(c, warm))

  test("a young filter answers maybe to everything, then trusts itself after one bucket length"):
    val b = new BloomBuckets(bucket, 1000, 0.001)
    val a = ids(1).head
    assert(b.mightContain(a, t0))
    assert(b.mightContain(a, t0.plus(bucket).minusSeconds(1)))
    assert(!b.mightContain(a, t0.plus(bucket)))

  test("no false negatives for everything added"):
    val b   = new BloomBuckets(bucket, 5000, 0.01)
    val all = ids(5000)
    b.mightContain(all.head, t0)
    b.add(all, warm)
    assert(all.forall(b.mightContain(_, warm)))

  test("the false positive rate stays near the target"):
    val b       = new BloomBuckets(bucket, 10000, 0.01)
    b.mightContain(ids(1).head, t0)
    b.add(ids(10000), warm)
    val unknown = ids(20000, seed = 2)
    val rate    = unknown.count(b.mightContain(_, warm)).toDouble / unknown.size
    assert(rate < 0.03, s"false positive rate $rate")

  test("an id survives one rotation and is gone after two"):
    val b  = new BloomBuckets(bucket, 1000, 0.001)
    val id = ids(1).head
    b.add(Seq(id), t0)
    assert(b.mightContain(id, t0.plus(bucket)))
    assert(!b.mightContain(id, t0.plus(bucket.multipliedBy(2))))
    // (the first assertion holds for the right reason: the id sits in the previous bucket, not only because the filter is young)
    val c  = new BloomBuckets(bucket, 1000, 0.001)
    c.add(Seq(id), t0)
    assert(!c.mightContain(ids(2).last, t0.plus(bucket)))
    assert(c.mightContain(id, t0.plus(bucket)))

  test("a long idle gap forgets everything"):
    val b  = new BloomBuckets(bucket, 1000, 0.001)
    val id = ids(1).head
    b.add(Seq(id), t0)
    assert(!b.mightContain(id, t0.plus(Duration.ofHours(5))))

  test("ids added after a rotation are kept for the next bucket"):
    val b  = new BloomBuckets(bucket, 1000, 0.001)
    val id = ids(1).head
    b.add(Seq(id), t0.plus(bucket))
    assert(b.mightContain(id, t0.plus(bucket.multipliedBy(2))))
    assert(!b.mightContain(id, t0.plus(bucket.multipliedBy(3))))

  test("partitions are independent and can be dropped"):
    val p  = new PartitionedBloom(bucket, 1000, 0.001)
    val id = ids(1).head
    p.mightContain("0", id, t0)
    p.mightContain("1", id, t0)
    p.add("0", Seq(id), warm)
    assert(p.mightContain("0", id, warm))
    assert(!p.mightContain("1", id, warm))
