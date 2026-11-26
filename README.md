# data-stream-normalizer

Real-time ingestion pipeline (ZIO Streams, Kafka, FastParse): parse, dedupe, DLQ, canonical events.

Status: M1, Kafka raw (JSON) to `usage.recorded.v1`, with a dead-letter topic. Dedup is M2; see `BRIEF.md` for the plan.

## Build

Tools (Java 25 Temurin, sbt) are pinned in `mise.toml` and `mise.lock`:

```
mise install
mise run verify   # format check, unit tests, 85% statement coverage gate
mise run test     # unit tests only
mise run it       # integration test: Kafka in Testcontainers (needs Docker)
mise run fmt      # format all sources
```

Layout: `domain` (pure logic), `app` (the service, packaged by sbt-native-packager), `benchmarks` (from M6).

## Image

```
mise run stage && docker build -t data-stream-normalizer .
```

CI (`.github/workflows/ci.yml`) runs the same steps and publishes `ghcr.io/bataillec/data-stream-normalizer` from `main` and `v*` tags.

## Pipeline (M1)

`usage.raw.v1` -> parse (FastParse) -> validate -> `usage.recorded.v1` (key `customer_id`) or `normalizer.dlq.v1` (key = source id) -> commit offsets.
Offsets are committed in batches only after the broker acknowledged the writes, so delivery is at-least-once: after a crash, records
between the last commit and the crash are produced again with the **same `event_id`** (UUIDv5 of source and `source_record_id`), and consumers deduplicate.
Settings are in `app/src/main/resources/application.conf`, each overridable by an environment variable (`KAFKA_BOOTSTRAP_SERVERS`, `INPUT_TOPIC`, ...).

### Raw record variants

Field names are matched ignoring case, `_`, `-` and spaces, with aliases. Three examples that normalize to the same event:

```json
{"customer_id":"0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10","feature_key":"API_CALLS_MONTHLY","amount":1200,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"a-1"}
{"customerId":"0B1F6C1E-3C1D-4F8E-9D7A-5A2C8E4B7F10","feature":"api-calls-monthly","quantity":"1,200","timestamp":1764065000,"id":"a-1"}
{"Account":"0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10","Metric":"api calls monthly","Value":" 1 200.0 ","time":1764065000123}
```

- Timestamps: ISO instant, ISO with offset, `yyyy-MM-dd HH:mm:ss` (read as UTC), epoch seconds (< 1e11) or epoch milliseconds.
- Amounts: integer >= 1, as a number or a string with `,`, `_` or spaces; `12.0` is accepted, `12.5` is not.
- `customer_id` must be a UUID in v1; no lookup from email or account code. `feature_key` must be in `allowed-feature-keys`.
- `source_record_id` absent: a SHA-256 hash of the canonical content is used (two legitimately identical records collapse into one).

### Dead letters

JSON with `error_code`, `reason` (no stack trace), `source_topic`, `source_partition`, `source_offset`, `failed_at`, the original `payload`,
and `source_key` / `traceparent` when present. Codes: `NOT_JSON`, `NOT_AN_OBJECT`, `PAYLOAD_TOO_LARGE`, `MISSING_FIELD`, `INVALID_CUSTOMER_ID`,
`UNKNOWN_FEATURE`, `INVALID_AMOUNT`, `INVALID_TIMESTAMP`.

### Testing

`mise run verify` runs unit tests and the 85% gate. The Kafka wiring (`app`) is excluded from that count and covered by
`mise run it`, which validates every canonical event against the JSON Schemas copied in `app/src/test/resources/contracts/events/`.
