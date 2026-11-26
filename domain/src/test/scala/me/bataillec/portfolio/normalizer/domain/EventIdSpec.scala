package me.bataillec.portfolio.normalizer.domain

import java.time.Instant
import java.util.UUID
import org.scalatest.funsuite.AnyFunSuite

class EventIdSpec extends AnyFunSuite:
  test("UUIDv5 matches the RFC 4122 reference value"):
    val dns = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
    assert(EventId.uuidV5(dns, "python.org") == UUID.fromString("886313e1-3b8a-5372-9b90-0c9aee199e5d"))

  test("the same source record always gets the same event id, a different one a different id"):
    assert(EventId.forRecord("KAFKA", "r1") == EventId.forRecord("KAFKA", "r1"))
    assert(EventId.forRecord("KAFKA", "r1") != EventId.forRecord("KAFKA", "r2"))
    assert(EventId.forRecord("KAFKA", "r1") != EventId.forRecord("CSV", "r1"))
    assert(EventId.forRecord("KAFKA", "r1").version == 5)

  test("content hash is stable and sensitive to every field"):
    val c = UUID.fromString("11111111-1111-4111-8111-111111111111")
    val t = Instant.parse("2026-11-25T10:00:00Z")
    val h = EventId.contentHash(c, "STORAGE_GB", 5, t)
    assert(h == EventId.contentHash(c, "STORAGE_GB", 5, t))
    assert(h.length == 32)
    assert(
      Set(
        h,
        EventId.contentHash(c, "STORAGE_GB", 6, t),
        EventId.contentHash(c, "API_CALLS_MONTHLY", 5, t),
        EventId.contentHash(c, "STORAGE_GB", 5, t.plusSeconds(1))
      ).size == 4
    )
