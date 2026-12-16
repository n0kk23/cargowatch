-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS alert_statuses
(
    key String,
    cluster_id String,
    alert_digest String,
    status String,
    changed_us Int64,
    actor String,
    version UInt64
)
ENGINE = KeeperMap(concat('/', currentDatabase(), '/alert_statuses'))
PRIMARY KEY key;
