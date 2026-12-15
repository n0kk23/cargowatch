-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_cluster_audit_events
(
    requested_us Int64,
    cluster_id LowCardinality(String),
    audit_id String,
    stage LowCardinality(String),
    actor String,
    namespace LowCardinality(String),
    outcome LowCardinality(String),
    verb LowCardinality(String),
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(requested_us, 'UTC'))
ORDER BY (requested_us, cluster_id, audit_id, stage);
