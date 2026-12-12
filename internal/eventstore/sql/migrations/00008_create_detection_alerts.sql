-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_detection_alerts
(
    cluster_id LowCardinality(String),
    event_time_us Int64,
    source LowCardinality(String),
    rule_id LowCardinality(String),
    event_key String
)
ENGINE = ReplacingMergeTree
ORDER BY (cluster_id, event_time_us, source, rule_id, event_key);

-- +goose Down
DROP TABLE IF EXISTS cargowatch_detection_alerts;
