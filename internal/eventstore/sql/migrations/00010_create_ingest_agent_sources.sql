-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS ingest_agent_sources
(
    cluster_id String,
    agent_id String,
    node_name String,
    source String,
    first_reported_us SimpleAggregateFunction(min, Int64),
    report SimpleAggregateFunction(max, Tuple(Int64, String, Int32))
)
ENGINE = AggregatingMergeTree
ORDER BY (cluster_id, agent_id, node_name, source);
