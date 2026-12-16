-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_cluster_runtime_events
(
    occurred_us Int64,
    cluster_id LowCardinality(String),
    node LowCardinality(String),
    exec_id String,
    event_type LowCardinality(String),
    namespace LowCardinality(String),
    pod String,
    container LowCardinality(String),
    payload String CODEC(ZSTD),
    pod_uid String MATERIALIZED JSONExtractString(payload, 'podUid')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(occurred_us, 'UTC'))
ORDER BY (occurred_us, cluster_id, node, exec_id, event_type);
