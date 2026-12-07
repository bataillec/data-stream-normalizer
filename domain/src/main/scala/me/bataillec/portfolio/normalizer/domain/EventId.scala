package me.bataillec.portfolio.normalizer.domain

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.UUID

/** Deterministic ids: the same record read twice gets the same `event_id`, which is what lets consumers deduplicate. */
object EventId:
  /** Namespace for every id this service creates. Never change it: it would change all ids. */
  val Namespace: UUID = UUID.fromString("5b0c3f0e-8a4e-4c3b-9d8e-2f6a1c7d4e90")

  /** RFC 4122 name-based UUID, version 5 (SHA-1). */
  def uuidV5(namespace: UUID, name: String): UUID =
    val sha = MessageDigest.getInstance("SHA-1")
    sha.update(ByteBuffer.allocate(16).putLong(namespace.getMostSignificantBits).putLong(namespace.getLeastSignificantBits).array())
    sha.update(name.getBytes(StandardCharsets.UTF_8))
    val h   = sha.digest()
    h(6) = ((h(6) & 0x0f) | 0x50).toByte
    h(8) = ((h(8) & 0x3f) | 0x80).toByte
    val bb  = ByteBuffer.wrap(h)
    UUID(bb.getLong, bb.getLong)

  /** `event_id` = UUIDv5(source, source_record_id). */
  def forRecord(source: String, sourceRecordId: String): UUID = uuidV5(Namespace, s"$source:$sourceRecordId")

  /** Namespace of the sales ids: a sale and a usage record with the same record id must not look like duplicates. Never change it. */
  val SalesNamespace: UUID = UUID.fromString("c7a1e5d2-3b94-4f6a-8e0d-91b4c6a2f7d3")

  /** Sales `event_id`. The type is part of the name, so a refund that reuses the id of its sale is still its own event. */
  def forSale(source: String, transactionType: String, sourceRecordId: String): UUID =
    uuidV5(SalesNamespace, s"$source:$transactionType:$sourceRecordId")

  /** Stand-in `source_record_id` for records that carry none: a hash of their canonical content. */
  def contentHash(customerId: UUID, featureKey: String, amount: Long, occurredAt: java.time.Instant): String =
    val canonical = s"$customerId|$featureKey|$amount|$occurredAt"
    MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8)).take(16).map(b => f"${b & 0xff}%02x").mkString
