-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_audit_events
(
    organization_id LowCardinality(String),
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
ORDER BY (organization_id, requested_us, cluster_id, audit_id, stage);

CREATE TABLE IF NOT EXISTS cargowatch_runtime_events
(
    organization_id LowCardinality(String),
    occurred_us Int64,
    cluster_id LowCardinality(String),
    node LowCardinality(String),
    exec_id String,
    event_type LowCardinality(String),
    namespace LowCardinality(String),
    pod String,
    container LowCardinality(String),
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(occurred_us, 'UTC'))
ORDER BY (organization_id, occurred_us, cluster_id, node, exec_id, event_type);

CREATE TABLE IF NOT EXISTS cargowatch_image_events
(
    organization_id LowCardinality(String),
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
ORDER BY (organization_id, occurred_us, cluster_id, node, source, event_id);
