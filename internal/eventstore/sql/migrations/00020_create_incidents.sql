-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS incidents
(
    key String,
    cluster_id String,
    namespace String,
    incident_id String,
    revision String,
    updated_us Int64,
    status String,
    severity String,
    assignee String,
    title String,
    summary String
)
ENGINE = KeeperMap(concat('/', currentDatabase(), '/incidents'))
PRIMARY KEY key;
