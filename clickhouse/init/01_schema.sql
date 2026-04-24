CREATE DATABASE IF NOT EXISTS analytics;

-- Raw MergeTree table: long-term storage, optimized for date + user/movie queries.
CREATE TABLE IF NOT EXISTS analytics.movie_events
(
    event_id        UUID,
    user_id         String,
    movie_id        String,
    event_type      LowCardinality(String),
    timestamp       DateTime64(3, 'UTC'),
    device_type     LowCardinality(String),
    session_id      String,
    progress_seconds Nullable(Int32),
    event_date      Date MATERIALIZED toDate(timestamp)
)
ENGINE = MergeTree
PARTITION BY event_date
ORDER BY (event_date, user_id, timestamp)
TTL event_date + INTERVAL 180 DAY;

-- Kafka Engine table: consumes Avro messages from the topic via Schema Registry.
CREATE TABLE IF NOT EXISTS analytics.movie_events_kafka
(
    event_id        String,
    user_id         String,
    movie_id        String,
    event_type      String,
    timestamp       Int64,
    device_type     String,
    session_id      String,
    progress_seconds Nullable(Int32)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka1:29092,kafka2:29092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'clickhouse-movie-events',
    kafka_format = 'AvroConfluent',
    kafka_num_consumers = 2,
    kafka_thread_per_consumer = 1,
    kafka_max_block_size = 1024,
    format_avro_schema_registry_url = 'http://schema-registry:8081';

-- Materialized View: moves rows from Kafka table into MergeTree, converting types.
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.movie_events_mv TO analytics.movie_events AS
SELECT
    toUUID(event_id)                     AS event_id,
    user_id,
    movie_id,
    event_type,
    toDateTime64(timestamp / 1000.0, 3, 'UTC') AS timestamp,
    device_type,
    session_id,
    progress_seconds
FROM analytics.movie_events_kafka;

-- Aggregated tables
CREATE TABLE IF NOT EXISTS analytics.agg_daily
(
    metric_date Date,
    metric_name LowCardinality(String),
    dimension   String,
    value       Float64,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (metric_date, metric_name, dimension);
