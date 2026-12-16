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
    payload String CODEC(ZSTD),
    exec_pod String MATERIALIZED if(
        JSONExtractString(payload, 'target', 'apiGroup') = ''
        AND JSONExtractString(payload, 'target', 'resource') = 'pods'
        AND JSONExtractString(payload, 'target', 'subresource') = 'exec',
        JSONExtractString(payload, 'target', 'name'), ''),
    exec_pod_uid String MATERIALIZED if(exec_pod = '', '', JSONExtractString(payload, 'target', 'uid')),
    exec_container LowCardinality(String) MATERIALIZED if(exec_pod = '', '', JSONExtractString(payload, 'execContainer')),
    exec_observed_us Nullable(Int64) MATERIALIZED if(exec_pod = '', NULL,
        toUnixTimestamp64Micro(parseDateTime64BestEffortOrNull(JSONExtractString(payload, 'observedAt'), 6, 'UTC')))
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(requested_us, 'UTC'))
ORDER BY (requested_us, cluster_id, audit_id, stage);
