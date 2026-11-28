# medialake-rs

A single, pure-Rust binary (~20–30 MiB RAM) that replaces three heavy JVM/Go workloads in a self-hosted media analytics lakehouse:

| Replaced component | Before (RAM) | After (`medialake-rs`) |
|---|---:|---:|
| Apache Flink (`watch-sessions` JobManager + TaskManager + K8s Operator) | ~3 430 MiB | ~25 MiB (combined) |
| Redpanda Connect (`lab-relay`: Jellyfin/Sonarr/Radarr webhooks + Alertmanager poll) | ~77 MiB | included in `serve` |
| Apache Spark CronJob (`spark-iceberg-maintenance`: compaction, snapshot expiry, `daily_watch`) | ~2 500 MiB spike | ~60 MiB (`maintenance` subcommand) |

## Architecture

100% pure Rust — no `librdkafka`, no JVM, no Python:
- **Kafka (`krafka`)**: consumer groups, manual offset commits, Kafka 3.9+ / 4.x protocol.
- **HTTP relay (`axum` + `reqwest`)**: `POST /jellyfin`, `/sonarr`, `/radarr` ➜ `media-events`; periodic Alertmanager polling with persistent 72 h deduplication ➜ `alerts-events`; `GET /healthz`, `GET /metrics`.
- **Stateful sessionizer (`redb`)**: matches `PlaybackStop` to the latest `PlaybackStart` per `(user, item_id)` with 24 h TTL, survives pod restarts, emits `watch-sessions` + `now-playing` (upsert keyed by `{"usr":"..."}`).
- **Apache Iceberg (`iceberg-rust` 0.11 + `iceberg-catalog-rest` + `iceberg-storage-opendal`)**: batched ZSTD-compressed Parquet writes directly to Lakekeeper + SeaweedFS S3 (zero empty snapshots!), plus atomic file compaction, snapshot expiration with file-by-file S3 cleanup, and `daily_watch` rollups.

## Usage

### Run the daemon (`serve`)

```bash
medialake serve \
  --http-addr 0.0.0.0:4195 \
  --kafka-brokers lab-kafka-kafka-bootstrap.lab.svc.cluster.local:9092 \
  --iceberg-rest-uri http://lakekeeper.lab.svc.cluster.local:8181/catalog \
  --s3-endpoint http://seaweedfs.lab.svc.cluster.local:8333
```

Safe shadow-testing on `-test` topics without touching production Iceberg tables:

```bash
medialake serve \
  --no-relay \
  --no-iceberg \
  --kafka-group-id medialake-watch-sessions-test \
  --topic-media-events media-events-test \
  --topic-watch-sessions watch-sessions-test \
  --topic-now-playing now-playing-test
```

### Run daily Iceberg maintenance (`maintenance`)

```bash
# Dry-run first
medialake maintenance --dry-run

# Real run (compaction + snapshot expiration + daily_watch 3-day rollup)
medialake maintenance \
  --expire-older-than-days 7 \
  --retain-last-snapshots 10 \
  --compact-min-files 2 \
  --daily-watch-lookback-days 3
```

## Kubernetes manifests

See [k8s/medialake.yaml](k8s/medialake.yaml) for ready-to-adapt Deployment, Service, PVC, and CronJob manifests.
