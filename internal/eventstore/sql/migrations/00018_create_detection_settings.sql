-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_detection_settings
(
    cluster_id String,
    rule_id String,
    enabled Bool,
    actor_id String,
    changed_us Int64 DEFAULT toUnixTimestamp64Micro(now64(6)),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (cluster_id, rule_id, version);
