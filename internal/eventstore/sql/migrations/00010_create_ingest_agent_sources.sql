-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS ingest_agent_sources
(
    cluster_id String,
    agent_id String,
    node_name String,
    source String,
    agent_version String,
    first_reported_us Int64,
    reported_us Int64,
    report_interval_seconds Int32,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (cluster_id, agent_id, node_name, source);
