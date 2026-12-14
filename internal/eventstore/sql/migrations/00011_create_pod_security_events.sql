-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_pod_security_events
(
    cluster_id LowCardinality(String),
    observed_us Int64,
    event_id String,
    namespace LowCardinality(String),
    pod_uid String,
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
ORDER BY (cluster_id, observed_us, event_id);

-- +goose Down
DROP TABLE IF EXISTS cargowatch_pod_security_events;
