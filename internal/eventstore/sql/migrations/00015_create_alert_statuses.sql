-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS alert_statuses
(
    cluster_id String,
    alert_digest String,
    status String,
    changed_us Int64,
    actor String,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (cluster_id, alert_digest);
