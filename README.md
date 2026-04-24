# Homework 5 — Online Cinema: Event Streaming + Analytics Pipeline

End-to-end event streaming + analytics pipeline for an online cinema:
**Kafka (2 brokers, KRaft) → ClickHouse (Kafka Engine + MergeTree) → Aggregation Service → PostgreSQL → S3 (MinIO)** with **Grafana** dashboards and **Schema Registry** (Avro).

Everything starts with a single `docker compose up -d --build`. Tests run with one script.

---

## Quick start

```bash
./run.sh          # build & start everything (docker-compose up -d --build)
./run_tests.sh    # run the full verification suite
```

Useful endpoints after the stack is up:

| Service | URL | Notes |
|---|---|---|
| Producer HTTP API | <http://localhost:8000/docs> | Swagger UI |
| Aggregator HTTP API | <http://localhost:8001/docs> | manual recompute / export |
| ClickHouse HTTP | <http://localhost:8123> | default user, no password |
| Schema Registry | <http://localhost:8081/subjects> | registered Avro schemas |
| Grafana | <http://localhost:3000> | anonymous admin access |
| MinIO console | <http://localhost:9002> | `minioadmin` / `minioadmin` |
| PostgreSQL | `localhost:5432` | `analytics` / `analytics` |
| Kafka | `localhost:9092`, `localhost:9093` | 2 brokers |

---

## Architecture

```
Movie Service (Producer) ─► Kafka (movie-events, 3 partitions, RF=2)
                              │
                              ▼
                      ClickHouse Kafka Engine
                              │  (Materialized View)
                              ▼
                      ClickHouse MergeTree (raw)
                              │
                              ▼
                      Aggregation Service ──► PostgreSQL (aggregates)
                          │        │
                          │        └──► S3 / MinIO (daily CSV)
                          ▼
                       Grafana dashboards (reads ClickHouse agg_daily)
```

Schema Registry holds the Avro schema; both the producer and ClickHouse reference it. ClickHouse uses the `AvroConfluent` format to consume messages directly from Kafka.

---

## Mapping to the task (1–10 points)

### 1. Kafka topic + schema (1 pt)

- Avro schema in [schemas/movie_event.avsc](schemas/movie_event.avsc) with all required fields: `event_id (UUID)`, `user_id`, `movie_id`, `event_type (enum)`, `timestamp (logical timestamp-millis)`, `device_type (enum)`, `session_id`, `progress_seconds (nullable int)`.
- Registered in **Schema Registry** on startup by the `kafka-init` container under subject `movie-events-value` (`docker-compose.yml`).
- Topic `movie-events` created with **3 partitions**, `replication.factor=2`, `min.insync.replicas=1`.
- **Partitioning key = `user_id`**. Rationale: ordering guarantees for one user's session are critical (VIEW_STARTED must arrive before VIEW_FINISHED for the same session, and all events from one session share the same `user_id`). Movie-level ordering is not meaningful for analytics.

### 2. Producer (1 pt)

[producer/app.py](producer/app.py) is a FastAPI service with:

- **HTTP API**: `POST /events` — validates the JSON body against the Avro schema fields/enums and publishes to Kafka; returns `{event_id, status}`. Returns 400 on validation errors.
- **Generator**: background thread (enabled by `GENERATOR_ENABLED=true`) simulates realistic user sessions — VIEW_STARTED → (PAUSED/RESUMED)* → VIEW_FINISHED, LIKED, SEARCHED — with monotonically growing `progress_seconds`.
- **Kafka producer** uses `acks=all`, idempotent producer, built-in retries with backoff, Avro + Schema Registry serialization, and logs every published event (`event_id`, `event_type`, `timestamp`).

### 3. ClickHouse ingestion (1 pt)

[clickhouse/init/01_schema.sql](clickhouse/init/01_schema.sql) defines:

- `analytics.movie_events_kafka` — **Kafka Engine** table reading `movie-events` with `format = AvroConfluent` and `format_avro_schema_registry_url = http://schema-registry:8081`.
- `analytics.movie_events` — **MergeTree** table. `PARTITION BY event_date` (materialized from `toDate(timestamp)`), `ORDER BY (event_date, user_id, timestamp)`. Choice: most queries filter by date and aggregate by user/movie; partitioning by day keeps DROP PARTITION cheap and sort key serves retention queries.
- `analytics.movie_events_mv` — **Materialized View** that converts the Kafka row into typed columns (Int64 → DateTime64, String → UUID) and inserts into the MergeTree table.
- `analytics.agg_daily` — ReplacingMergeTree used by Grafana and the aggregator for materialized metrics.

Schemas are applied on first start via `/docker-entrypoint-initdb.d`, so no manual steps.

### 4. Integration test (1 pt)

[tests/test_pipeline.py](tests/test_pipeline.py) publishes an event through the producer HTTP API with a unique `user_id`, then polls ClickHouse until the event appears — verifying the full path Kafka → Kafka Engine → MV → MergeTree. It's repeatable (uses unique IDs per run) and is invoked by `./run_tests.sh` without manual steps.

### 5. Aggregation service + PostgreSQL (3 pts)

[aggregator/app.py](aggregator/app.py) runs in its own container. It:

- Connects to **ClickHouse** (reads raw events) and **PostgreSQL** (writes aggregates). It is not connected to Kafka.
- Runs on a schedule (`APScheduler`, interval = `SCHEDULE_INTERVAL_SECONDS` env var, default 60 s). Each cycle recomputes today and yesterday.
- Exposes `POST /recompute?d=YYYY-MM-DD` for manual recompute of a specific date.
- Logs the start and end of every cycle: `aggregation cycle done date=... rows=N elapsed=M.MMs`.
- Computes: **DAU** (`uniqExact(user_id)`), **avg_view_seconds** (`avg(progress_seconds)` for VIEW_FINISHED), **top_movie_views** (per-movie dimension), **view_conversion** (VIEW_FINISHED/VIEW_STARTED), **dau_by_device**, and **retention_d1 / retention_d7** using a cohort subquery (users whose first event is on day *D*, returning on *D+1* / *D+7*).
- Materializes all aggregates in **ClickHouse** `agg_daily` (used by Grafana) **and** upserts to PostgreSQL.
- PostgreSQL schema ([postgres/init/01_schema.sql](postgres/init/01_schema.sql)): `aggregates(metric_date, metric_name, dimension, value, computed_at)` with PK `(metric_date, metric_name, dimension)`. Writes use `INSERT … ON CONFLICT DO UPDATE` → **idempotent**; errors are retried with backoff and logged.

### 6. Grafana dashboard (1 pt)

Provisioned datasource + dashboard — no manual setup.

- [grafana/provisioning/datasources/clickhouse.yml](grafana/provisioning/datasources/clickhouse.yml) — ClickHouse datasource (`clickhouse:9000`).
- [grafana/dashboards/cinema.json](grafana/dashboards/cinema.json) — dashboard with:
  - **Retention Cohort Heatmap** (required). Pivot table: rows = cohort (first-activity date), columns = Day 0..Day 7, cells = % of cohort active that day. Uses `dateDiff` + per-cohort CTE in ClickHouse.
  - **DAU** time series, **View Conversion** time series, **Top movies** bar gauge, **DAU by device** pie chart. All pull from the materialized `agg_daily` table, not raw events.

### 7. S3 export (1 pt)

- MinIO runs in `docker-compose.yml` and a `minio-init` container creates the `movie-analytics` bucket on startup.
- Each aggregation cycle also exports **yesterday's** aggregates to `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.csv` (overwriting previous export — dedup by object key).
- Manual export via `POST /export?d=YYYY-MM-DD` on the aggregator.
- CSV contains: `metric_date, metric_name, dimension, value, computed_at` for all metrics of that day.
- Errors are retried with backoff; failure is logged and the next scheduled run will retry.

### 8. Fault-tolerant Kafka (1 pt)

- **2 Kafka brokers** (`kafka1`, `kafka2`) in KRaft mode (no Zookeeper, both are also controllers).
- Topic `movie-events`: **`replication.factor=2`**, **`min.insync.replicas=1`**, internal topics (`__consumer_offsets`, transaction log) also replicated.
- **Schema Registry** storage topic is replicated with RF=2.
- **Health checks** on every service: `kafka1`, `kafka2`, `schema-registry`, `clickhouse`, `postgres`, `minio`. Downstream services use `depends_on: condition: service_healthy` / `service_completed_successfully`.

---

## Testing manually

```bash
# Publish one event via HTTP API
curl -s -X POST http://localhost:8000/events -H 'Content-Type: application/json' -d '{
  "user_id": "u1", "movie_id": "m1", "event_type": "VIEW_STARTED",
  "device_type": "DESKTOP", "session_id": "s1", "progress_seconds": 0
}'

# Count events in ClickHouse
curl -s 'http://localhost:8123/?query=SELECT%20count()%20FROM%20analytics.movie_events'

# Trigger aggregation for today
curl -s -X POST http://localhost:8001/recompute

# List aggregates from PostgreSQL (via aggregator)
curl -s http://localhost:8001/aggregates | python3 -m json.tool | head -40

# Trigger S3 export for today
curl -s -X POST "http://localhost:8001/export?d=$(date -u +%F)"
```

## Tear down

```bash
docker compose down -v
```
