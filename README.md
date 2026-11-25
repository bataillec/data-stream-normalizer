# data-stream-normalizer

Real-time ingestion pipeline (ZIO Streams, Kafka, FastParse): parse, dedupe, DLQ, canonical events.

Status: M0, repository skeleton. The pipeline is an empty placeholder; see `BRIEF.md` for the plan.

## Build

Tools (Java 25 Temurin, sbt) are pinned in `mise.toml` and `mise.lock`:

```
mise install
mise run verify   # format check, unit tests, 85% statement coverage gate
mise run test     # unit tests only
mise run fmt      # format all sources
```

Layout: `domain` (pure logic), `app` (the service, packaged by sbt-native-packager), `benchmarks` (from M6).

## Image

```
mise run stage && docker build -t data-stream-normalizer .
```

CI (`.github/workflows/ci.yml`) runs the same steps and publishes `ghcr.io/bataillec/data-stream-normalizer` from `main` and `v*` tags.
