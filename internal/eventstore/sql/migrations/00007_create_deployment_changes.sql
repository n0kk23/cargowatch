-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_deployment_changes
(
    cluster_id LowCardinality(String),
    namespace LowCardinality(String),
    deployment String,
    created_us Int64,
    deployment_uid String,
    generation Int64,
    previous_generation Int64,
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
ORDER BY (cluster_id, namespace, deployment, created_us, deployment_uid, generation, previous_generation);

-- +goose Down
DROP TABLE IF EXISTS cargowatch_deployment_changes;
