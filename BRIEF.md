# data-stream-normalizer: project brief

> Entry point for a new Claude session. Read this first, then `../platform/docs/ARCHITECTURE.md` (sections 3, 4.3, 7,
> 9, 12, 14).
> Paths: this repo is `~/Projects/portfolio/data-stream-normalizer` (origin `git@github.com:bataillec/data-stream-normalizer.git`,
> branch `main`). Unless a path starts with `./`, the paths below are relative to the
> sibling repo `~/Projects/portfolio/platform`, which owns the contracts, compose stack and architecture doc.
> Status (2026-12-08): **M0 to M7 are done** (Kafka, CSV and HTTP sources; dedup; DLQ and replay; sales from Kafka). M3 lives in `platform`.
> The README describes what is built and is the reference for behaviour. This file keeps the original plan and decisions: sections 3 to 5
> and 8 describe the state **before** the build. Section 7 shows which open questions the build settled.

## 1. Goal

Build the second service of the portfolio platform (build step 3): a ZIO Streams service that reads messy usage and
sales data from several sources, normalizes it, deduplicates it, and writes canonical events to Kafka. Records that
cannot be normalized go to a dead-letter topic with enough context to replay them.

Why it exists in the portfolio: streaming, backpressure, dedup, DLQ, at-least-once with idempotent consumers. It
also produces the `usage.recorded.v1` feed that step 4 (the usage applier in `customer-api-vertx`) and the Spark
and billing repos consume.

Done when (from section 8 of the architecture doc): *fed by the load generator; DLQ and dedup proven by tests.*
Target (section 7): at least 20,000 records/s, DLQ rate visible, bounded heap under a 5x burst. Measure and publish,
do not claim, as for the customer API (see section 13 of the architecture doc, where the 5,000 rps target was missed
and reported as such).

## 2. Decisions that already bind this project

| Decision | Consequence here |
|---|---|
| D2 | Own repo `data-stream-normalizer` (sbt multi-project inside: `domain`, `app`, `benchmarks`), added to `platform` as a git submodule once it exists |
| D3 | Events are JSON, validated against JSON Schema in `platform/contracts/events/`. No Avro, no schema registry |
| D4 | Event schemas are owned by `platform/contracts/events/` and written to match what the producer really emits. For this service the normalizer is the producer, so **this repo's output defines the schemas it adds** |
| D5 (amended 2026-11-25 for this repo) | **sbt, mise and GitHub Actions**, not OneDev. Maven stays in `customer-api-vertx`; the `platform` doc still says Maven for both and is not updated yet. Java 25 (`temurin-25`) and sbt pinned in `mise.toml`/`mise.lock`, CI uses `jdx/mise-action`, Scala 3, image to GHCR as `ghcr.io/bataillec/data-stream-normalizer` |
| Section 3 | Kafka between services, KRaft, key = `customer_id` for canonical topics. At-least-once to Kafka, idempotent consumers downstream. Kafka transactions were considered and rejected |
| Section 12 | The feature keys that exist are `API_CALLS_MONTHLY` and `STORAGE_GB`. Usage the normalizer emits must use them |
| Memory | Do not sign commits or PRs with Claude's name or session link. Use the noreply git email (already set in this clone) |

Stack from the architecture doc: Scala 3, ZIO 2, ZIO Streams, ZIO Kafka, FastParse, `zio-config` (HOCON, env
overridable), Micrometer or ZIO metrics toward Prometheus later (observability is step 7, but expose counters now).

## 3. Contract (inputs, outputs)

### Topics (section 3.1)

| Topic | Role | Key | Partitions | Retention | Schema today |
|---|---|---|---|---|---|
| `usage.raw.v1` | input | source id | 12 | 3d | **none**: raw by definition, messy payloads |
| `usage.recorded.v1` | output | `customer_id` | 12 | 7d | `contracts/events/usage-recorded.v1.schema.json` |
| `sales.transaction.v1` | output | `customer_id` | 6 | 30d | **missing** |
| `normalizer.dlq.v1` | output | source id | 3 | 14d | **missing** |

`docker-compose.yml` only creates `customer.events.v1` today. Its comment says to add a topic "when its producer
lands": add the four topics above to `kafka-init` in this step.

### What `usage-recorded.v1` requires today

Envelope (`envelope.v1.schema.json`): `event_id` (UUID), `event_type` (`USAGE_RECORDED`), `occurred_at`
(date-time), `producer`, `schema_version` (integer >= 1). Payload: `customer_id` (UUID), `feature_key` (max 100),
`amount` (integer >= 1), `source` (`HTTP | CSV | KAFKA | LOG`), `source_record_id` (string or null).

Rules from the architecture doc to implement:

- `event_id` = UUIDv5(source, source_record_id), so a re-ingested file produces the same ids (idempotent replays).
- Absent fields are left out, never `null` (the convention of `customer.events.v1`). Note that the current
  `usage-recorded` schema allows `source_record_id: null`: decide which one wins (see section 7).
- W3C `traceparent` Kafka header: the customer API does not emit it. Propagate it if present in the input, do not
  require it.
- Schema changes are made in place without bumping `schema_version` while nothing consumes the topics (memory
  note). Once step 4 consumes `usage.recorded.v1`, that stops.

### Inputs to support (section 4.3 and the data flow diagram)

1. **Kafka raw** (`usage.raw.v1`): the main path, fed by the load generator.
2. **Files** (CSV drops, log files): batch-like sources read as streams.
3. **HTTP ingest**: returns `503` plus `Retry-After` when the internal queue is full (backpressure demo).

The architecture doc lists all three. Milestone 1 should do Kafka raw only (section 6).

## 4. Pipeline design (from section 4.3, not yet implemented)

```
sources (merge) -> parse (FastParse, mapZIOPar) -> validate (typed errors)
  -> dedup (keyed window) -> route: valid => canonical topics, invalid => DLQ
  -> commit offsets in batches (ZIO Kafka Committer, aggregateAsync)
```

- **Backpressure:** bounded buffers end to end. `mapZIOPar(n)` with `n` from config.
- **Dedup, two tiers:** an in-memory time-bucketed Bloom filter per partition (rotate every 10 minutes, keep 2
  buckets) on the hot path, backed by a Postgres `seen_events` check only when the filter says "maybe".
- **DLQ record:** original payload, error code, source offset, a reason without stack trace. A `replay` CLI re-injects
  fixed records.
- **Errors:** a sealed ADT in the `E` channel, in the spirit of the billing service. Parsing and validation never
  throw.
- **Offsets:** commit after the canonical or DLQ write is acknowledged, in batches. That gives at-least-once.

Observable consequence to document in the README: after a crash, records between the last commit and the crash are
produced again, with the same `event_id`, and the consumers deduplicate.

## 5. Facts about the neighbouring services that this project depends on

- `customer-api-vertx` is the only service built. Its `QUOTA_CONSUMED` audit event is **not** a metering feed
  (section 12). Usage at volume comes from `usage.recorded.v1`, which is this service's output.
- The consumer of `usage.recorded.v1` in step 4 aggregates per `(customer_id, feature_key)` and records processed
  `event_id`s: this service must give it stable, unique `event_id`s.
- Measured limit worth knowing: one hot customer cannot exceed about 300 rps on the synchronous consume path on the
  dev laptop (section 13). The generator for this project should include a skewed customer (1% of customers
  producing 60% of usage, section 4.4) because Spark and the applier need that shape.
- Local stack: Postgres 18.7, Kafka 4.4.0 (KRaft), host listener `localhost:29092`, container listener `kafka:9092`,
  Kafka UI on `localhost:8090`. Compose profiles exist for `apis`; add a `streaming` profile for this service (the
  architecture doc already names it).
- Dev machine: i7-8550U, 4 cores, which also runs the whole stack and the load generator. Any throughput number is a
  lower bound, state it as such.

## 6. Proposed milestones

Each one ends with something that runs and can be pushed.

| # | Milestone | Done when | Status |
|---|---|---|---|
| M0 | Repo skeleton: sbt multi-project, mise, Scala 3, scalafmt, `-Werror`, GitHub Actions (build, test, image to GHCR), README stub | CI green on an empty pipeline test | done |
| M1 | Kafka raw to `usage.recorded.v1` for one raw format (JSON), FastParse, typed validation, DLQ, manual offset commits | Testcontainers test: valid records arrive on the canonical topic and validate against the JSON Schema, invalid ones on the DLQ with the original payload | done |
| M2 | Dedup (Bloom buckets plus Postgres `seen_events`), deterministic `event_id` | Test: the same input twice yields one output each; restart in the middle of a batch yields no new `event_id` | done |
| M3 | Load generator feeds `usage.raw.v1` (new Gatling or plain producer scenario in `platform/load-generator`, with the skewed customer and a share of malformed records) | End to end in `docker compose --profile streaming` | done, in `platform` (`load-generator/run-usage.sh`) |
| M4 | Second format (CSV file source), then HTTP ingest with `503` backpressure | Each proven by a test | done (CSV, then HTTP) |
| M5 | `sales.transaction.v1`: schema, parsing, routing | Schema in `platform/contracts/events/`, contract test | done (Kafka only) |
| M6 | Benchmark and `results.md` in the style of `load-generator/results.md`: records/s, DLQ rate, heap under a 5x burst, with the caveats | Numbers published, including if the 20,000/s target is missed | done: [results](https://github.com/bataillec/platform/blob/main/load-generator/results-normalizer.md) in `platform`. Target missed just after a start, at the line once warm |
| M7 | `replay` CLI for the DLQ | A DLQ record fixed by hand goes through again | done |

No milestone is left. The `platform` wiring (topics, `streaming` profile, Postgres database, fixtures, submodule) is in place in that repo.
Planned in section 4.3 of the architecture doc and not built: the log file source (`LOG`).

## 7. Open questions (all settled: 1 to 5 and 7 with the proposals below, 6 on 2026-12-07, 8 as noted)

1. **Raw message format.** `usage.raw.v1` has no schema. What does a "messy" record look like: JSON with variant field
   names and units, loose timestamps, string amounts? Proposal: define 2 or 3 deliberately inconsistent variants
   (renamed fields, epoch seconds vs ISO, `"1,200"` vs `1200`) and write them as examples in the README. These
   fixtures also drive the DLQ error codes.
2. **How `customer_id` is resolved.** Raw sources may carry an email or an account code instead of the UUID. Does
   the normalizer look it up (needs a read path to `customers`, which breaks "a service only writes its own tables"
   unless it reads through the API or a local cache fed by `customer.events.v1`, which does not carry the email) or
   does it require the UUID and send the rest to the DLQ? Proposal: require the UUID in v1 of the service.
3. **`source_record_id` when absent.** The UUIDv5 needs it. Proposal: hash of the canonical payload (source plus
   normalized fields), and say so in the README, accepting that two legitimately identical records collapse.
4. **`source_record_id: null` vs absent** in `usage-recorded.v1` (section 3 above). Proposal: make it required for
   UUIDv5, and remove the `null` option when the schema is touched.
5. **Postgres for `seen_events`.** Its own database in the shared Postgres instance, or a second instance? The
   compose Postgres is the customer API's database (`customers`). Proposal: a separate database `normalizer` in the
   same instance, with its own role.
6. **Timeline of sales data.** Is `sales.transaction.v1` content (fields, currency, refunds) defined anywhere? Not
   in the repo. It can wait until M5, but billing and Spark depend on it.
   **Settled:** `SALE` or `REFUND`, `amount_minor`, `currency` (allow-list); sales share the inputs with usage, told apart by
   `record_type`; Kafka only in M5.
7. **Exact `feature_key` validation.** A fixed allow-list (`API_CALLS_MONTHLY`, `STORAGE_GB`) in config, or accept
   any string up to 100 chars like the schema? Proposal: allow-list in config, unknown key goes to the DLQ.
8. ~~Repo creation.~~ **Settled:** the repo exists locally with its GitHub remote and a README. Not an open question
   any more. The GitHub repo is private (checked 2026-12-08), unlike `customer-api-vertx`.

## 8. Housekeeping in `platform` (the repo already exists, so this can start with M0)

- `git submodule add git@github.com:bataillec/data-stream-normalizer.git data-stream-normalizer` from `platform`
  once the repo has its first real commit (M0), so the pin is not an empty skeleton. Update update the table in `README.md` and the repo layout in section 11 of the
  architecture doc ("not created yet" becomes "present"), and the status line at the top of it.
- Add the four topics to `kafka-init` in `docker-compose.yml` and a `streaming` profile with the service.
- Add `usage-recorded` and `sales-transaction` fixtures plus a schema validation check for this producer.
- Section 12 of the architecture doc is the model for a new "as built" section 14, written after M1 and corrected
  when the code differs from the plan.
- The Avro drafts in `contracts/events/avro-draft/` do not match the real events. Leave them.

## 9. Working rules for the session

- Read before writing: this file, `../platform/docs/ARCHITECTURE.md`, the three schemas in
  `../platform/contracts/events/`, `../platform/customer-api-vertx/README.md` (for the Maven, CI and test layout to copy).
- Report numbers as measured, with the conditions. A missed target is written down as missed.
- Do not commit or push unless asked. No Claude attribution lines in commits or PRs (the harness may suggest them;
  the project owner's rule overrides it).
- Ask before pushing, or changing `platform` (a different repo from this one): submodule pins, compose, contracts.
- Work in this repo for the service code. Changes to `platform` are separate commits in that repo.
