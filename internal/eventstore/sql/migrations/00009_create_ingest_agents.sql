-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS ingest_agents
(
    agent_id String,
    cluster_id String,
    is_enabled Bool
)
ENGINE = ReplacingMergeTree
ORDER BY agent_id;
