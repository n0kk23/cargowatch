-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS ingest_source_progress
(
    cluster_id String,
    source String,
    processed_us Int64
)
ENGINE = ReplacingMergeTree(processed_us)
ORDER BY (cluster_id, source);
