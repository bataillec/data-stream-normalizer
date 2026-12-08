# data-stream-normalizer

Real-time ingestion pipeline (ZIO Streams, Kafka, FastParse): parse, dedupe, DLQ, canonical events.

Status: M7. Kafka raw (JSON), CSV files and HTTP ingest to `usage.recorded.v1`, sales from Kafka to `sales.transaction.v1`, with a dead-letter topic, a replay command and deduplication. [Benchmark](https://github.com/bataillec/platform/blob/main/load-generator/results-normalizer.md) on one laptop: about 20,000 records/s once warm, 14,000/s just after a start. See `BRIEF.md` for the plan.

## Build

Tools (Java 25 Temurin, sbt) are pinned in `mise.toml` and `mise.lock`:

```
mise install
mise run verify   # format check, unit tests, 85% statement coverage gate
mise run test     # unit tests only
mise run it       # integration tests: Kafka and Postgres in Testcontainers (needs Docker)
mise run fmt      # format all sources
```

Layout: `domain` (pure logic), `app` (the service, packaged by sbt-native-packager), `benchmarks` (empty: M6 measured the packaged service, there are no JMH benchmarks).

## Image

```
mise run stage && docker build -t data-stream-normalizer .
```

CI (`.github/workflows/ci.yml`) runs the same steps and publishes `ghcr.io/bataillec/data-stream-normalizer` from `main` and `v*` tags.

## Pipeline

`usage.raw.v1` -> parse (FastParse) -> validate -> dedup -> `usage.recorded.v1` (key `customer_id`) or `normalizer.dlq.v1` (key = source id) -> commit offsets.
Offsets are committed in batches only after the broker acknowledged the writes, so delivery is at-least-once: after a crash, records
between the last commit and the crash are produced again with the **same `event_id`** (UUIDv5 of source and `source_record_id`), and consumers deduplicate. The dedup stage below removes most of those repeats.
Settings are in `app/src/main/resources/application.conf`, each overridable by an environment variable (`KAFKA_BOOTSTRAP_SERVERS`, `INPUT_TOPIC`, ...).

### Deduplication

Two tiers, applied per batch to the valid events just before they are written:

1. An in-memory Bloom filter per source partition (two time buckets, rotated every `dedup.bucket-length`, 10 minutes by default). "Never seen" skips Postgres.
2. A Postgres table `seen_events(event_id, first_seen_at)` that is only queried for ids the filter may know ("maybe").

Ids are recorded **after** Kafka acknowledged the write and before offsets are committed, so a crash replays records instead of losing them.
Rows older than `dedup.retention` (3 days, the raw topic retention) are deleted every `dedup.purge-interval`. The schema is created by Flyway at startup
(`app/src/main/resources/db/migration`). Counters: `normalizer_records_total{outcome="duplicate"}` and `normalizer_seen_store_failures_total`.

Behaviours worth knowing:

- **After a restart the filter is empty**, so for its first `bucket-length` it answers "maybe" to everything and every id is checked in Postgres. A replay after a restart is therefore dropped too.
- **The window is per partition.** Duplicates of a record are detected when they land in the same raw partition, which holds when the Kafka key is the source id. The same record sent under two different keys can land in two partitions, and is only caught while one of the filters is still cold.
- **Postgres down: the pipeline keeps going** on the in-memory tier. The effect is that some duplicates can reach `usage.recorded.v1`; they carry the same `event_id`, so consumers still deduplicate. The failure is logged and counted.
- A crash after the write is acknowledged and before the id is recorded produces the record again with the same `event_id` (at-least-once, as before).
- The Bloom filter has false positives (1% by default), which only cost a Postgres lookup: a "maybe" is always confirmed against the table.

### CSV files

Set `CSV_ENABLED=true` and `CSV_INPUT_DIR`. Every `*.csv` in that folder (polled every `csv.poll-interval`, 5 s) is read as a stream of rows and goes through the same
parse, dedup and write path as Kafka records, with `source` = `CSV`. Format: UTF-8, comma separated, a header row, fields optionally quoted (`""` is a quote);
**no multi-line fields**. Header names use the same aliases as the JSON variants, and an empty cell counts as an absent field (`MISSING_FIELD`).

- Drop files **atomically** (write elsewhere or under another extension, then rename into the folder), or a half-written file is read.
- A file whose rows were all acknowledged moves to `processed/<name>.<epoch-ms>`; one without a usable header moves to `failed/`. If Kafka fails, the file stays and is read again on the next poll.
- Without an `id` column the record id is `<file name>:<line number>`, so dropping the same file again yields the same `event_id`s and the dedup drops them. The same record id sent over Kafka gets a different `event_id` (the source is part of the UUIDv5).
- Bad rows go to the DLQ with `source_topic` = `csv:<file>`, `source_offset` = the line number (the header is line 1), `payload` = the raw line, key = the file name. New code: `INVALID_CSV` (unparseable line or wrong number of cells).
- Dropping a file again writes its bad rows to the DLQ again (only valid events are deduplicated).
- Counter: `normalizer_csv_files_total{result="processed"|"failed"}`.

### HTTP ingest

Set `HTTP_ENABLED=true` (port `HTTP_PORT`, 8081). `POST /ingest` takes one JSON object or an array of them, in the same variants as the Kafka records, with `source` = `HTTP`.

| Status | Meaning |
|---|---|
| `202` `{"accepted":n}` | The records are queued. They reach Kafka afterwards, so this is **not** a delivery guarantee: if the response is lost, post again (ids are stable, the dedup drops repeats). |
| `503` + `Retry-After` | The request does not fit: `http.queue-capacity` (10,000) records are already accepted and not yet written to Kafka. **All or nothing**, no part of the request is queued. |
| `400` | The body is not JSON. A JSON element that is not a usable record is **accepted** and becomes a dead letter. |
| `413` | The body exceeds `http.max-body-bytes` (1 MiB). |

- Backpressure is real, not a buffer that hides a slow Kafka: the capacity counts records until their write is acknowledged, and a failing write is retried with backoff, so a Kafka outage fills the queue and clients get `503`.
- Headers: `traceparent` is propagated to the event; `X-Source-Id` is the dead-letter key (default `http`) and the dedup window is shared by all HTTP records.
- Dead letters: `source_topic` = `http`, `source_offset` = a sequence number that restarts at 0 with the process.
- Records accepted but not yet written are lost if the process crashes (the client already got its `202`).

### Raw record variants

Field names are matched ignoring case, `_`, `-` and spaces, with aliases. Three examples that normalize to the same event:

```json
{"customer_id":"0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10","feature_key":"API_CALLS_MONTHLY","amount":1200,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"a-1"}
{"customerId":"0B1F6C1E-3C1D-4F8E-9D7A-5A2C8E4B7F10","feature":"api-calls-monthly","quantity":"1,200","timestamp":1764065000,"id":"a-1"}
{"Account":"0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10","Metric":"api calls monthly","Value":" 1 200.0 ","time":1764065000123}
```

- Timestamps: ISO instant, ISO with offset, `yyyy-MM-dd HH:mm:ss` (read as UTC), epoch seconds (< 1e11) or epoch milliseconds.
- Amounts: integer >= 1, as a number or a string grouped with `,`, `_` or any whitespace, including Unicode spaces such as U+00A0 and U+202F; `12.0` is accepted, `12.5` is not.
- `customer_id` must be a UUID in v1; no lookup from email or account code. `feature_key` must be in `allowed-feature-keys`.
- `source_record_id` absent: a SHA-256 hash of the canonical content is used (two legitimately identical records collapse into one).

### Sales records

Sales share the inputs with usage. `record_type` says which a record is: `sale` or `refund` go to `sales.transaction.v1` (key `customer_id`);
`usage`, or no `record_type`, is usage as above; anything else is a dead letter. **Only Kafka accepts sales for now**: over CSV or HTTP they are
dead-lettered with `SALES_NOT_ACCEPTED`.

```json
{"record_type":"sale","customer_id":"0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10","amount_minor":4999,"currency":"EUR","occurred_at":"2026-12-07T10:00:00Z","transaction_id":"tx-1"}
```

- `amount_minor` (or `amount_cents`, `total_minor`, `total_cents`) is a positive integer in the minor unit of the currency. A bare `amount` is not read, because its unit is unknown. A refund is positive too: its type says to subtract it.
- `currency` (or `currency_code`, `ccy`) must be in `allowed-currencies` (`EUR`, `USD`, `GBP`).
- `transaction_id` (or `tx_id`, or the usage id aliases) is **required**: with a content hash, two identical purchases would collapse into one.
- `event_id` is a UUIDv5 of source, transaction type and record id, in a namespace of its own. A sale never deduplicates against a usage record, and a refund that reuses the id of its sale is kept.

### Dead letters

JSON with `error_code`, `reason` (no stack trace), `source_topic`, `source_partition`, `source_offset`, `failed_at`, the original `payload`,
and `source_key` / `traceparent` when present. Codes: `NOT_JSON`, `NOT_AN_OBJECT`, `PAYLOAD_TOO_LARGE`, `MISSING_FIELD`, `INVALID_CUSTOMER_ID`,
`UNKNOWN_FEATURE`, `INVALID_AMOUNT`, `INVALID_TIMESTAMP`, `INVALID_CSV`,
`UNKNOWN_RECORD_TYPE`, `UNKNOWN_CURRENCY`, `SALES_NOT_ACCEPTED`.

### Replaying dead letters

The service binary also has a `replay` command. It needs Kafka only (same settings and environment variables), and runs while the service does.

```
bin/data-stream-normalizer replay export dead.jsonl [--code UNKNOWN_FEATURE]
# edit dead.jsonl: fix each "payload", delete the lines you do not want to send
bin/data-stream-normalizer replay send dead.jsonl [--dry-run]
```

To run it in the compose stack, see [section 14 of the architecture doc](https://github.com/bataillec/platform/blob/main/docs/ARCHITECTURE.md#14-as-built-data-stream-normalizer-m1-to-m7).

- `export` writes the dead letters present on the topic, one JSON object per line. A payload that is a JSON object is written as one, so it can be edited directly. It does not overwrite an existing file.
- `send` runs every line through the normalizer first. A record that would be rejected again is **not sent**: it is logged with its line number, and the exit code is 1. The others are sent to `usage.raw.v1` with the original key and `traceparent`, so they take the normal path.
- **A replayed record is a Kafka record.** Its event has `source` = `KAFKA`, also when it first arrived over CSV or HTTP. A CSV line has to be rewritten as a JSON object; without an id of its own it keeps `<file>:<line>` as `source_record_id`. A sale refused with `SALES_NOT_ACCEPTED` is accepted on replay.
- Sending the same file twice gives the same `event_id`s, which the dedup drops (subject to the limits under [Deduplication](#deduplication)).
- Nothing is removed from the dead-letter topic: the next `export` lists replayed records again, until the topic retention drops them.

### Testing

`mise run verify` runs unit tests and the 85% gate. The Kafka and Postgres wiring (`app`) is excluded from that count and covered by
`mise run it`, which validates every canonical event against the JSON Schemas copied in `app/src/test/resources/contracts/events/`, proves that a
repeated record produces one output, and that re-reading the whole raw topic with an empty filter (a restart) produces no new output.
