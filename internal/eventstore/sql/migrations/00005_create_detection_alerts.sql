-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_detection_alerts
(
    cluster_id LowCardinality(String),
    event_time_us Int64,
    source LowCardinality(String),
    rule_id LowCardinality(String),
    event_key String,
    sequence String DEFAULT '',
    namespace String DEFAULT '',
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (cluster_id, event_time_us, source, rule_id, event_key);
