-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS ingest_agents
(
    agent_id String,
    cluster_id String,
    is_enabled Bool,
    version UInt64
)
ENGINE = KeeperMap(concat('/', currentDatabase(), '/ingest_agents'))
PRIMARY KEY agent_id;
