-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS incident_changes
(
    cluster_id String,
    incident_id String,
    revision String,
    parent String,
    payload String CODEC(ZSTD)
)
ENGINE = MergeTree
ORDER BY (cluster_id, incident_id, revision);
