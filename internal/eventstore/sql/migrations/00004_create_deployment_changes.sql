-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_deployment_changes
(
    cluster_id LowCardinality(String),
    namespace LowCardinality(String),
    deployment String,
    created_at DateTime64(9, 'UTC'),
    deployment_uid String,
    generation Int64,
    previous_generation Int64,
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
ORDER BY (cluster_id, namespace, deployment, created_at, deployment_uid, generation, previous_generation);
