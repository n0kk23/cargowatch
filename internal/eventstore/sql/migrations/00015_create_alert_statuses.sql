-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS alert_statuses
(
    cluster_id String,
    alert_digest String,
    status String,
    changed_us Int64,
    actor String
)
ENGINE = ReplacingMergeTree
ORDER BY (cluster_id, alert_digest);
