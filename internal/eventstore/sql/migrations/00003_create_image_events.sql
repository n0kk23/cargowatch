-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargo_image_events
(
    occurred_us Int64,
    cluster_id LowCardinality(String),
    node LowCardinality(String),
    source LowCardinality(String),
    event_id String,
    pod_uid String,
    image_id String,
    event_kind LowCardinality(String),
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(occurred_us, 'UTC'))
ORDER BY (occurred_us, cluster_id, node, source, event_id);
