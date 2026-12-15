-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS ingest_agents
(
    agent_id String,
    cluster_id String,
    is_enabled Bool,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY agent_id;
