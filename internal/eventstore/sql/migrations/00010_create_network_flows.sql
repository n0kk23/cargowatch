-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_network_flows
(
    cluster_id LowCardinality(String),
    observed_us Int64,
    flow_id String,
    source_namespace LowCardinality(String),
    source_pod String,
    destination_namespace LowCardinality(String),
    destination_pod String,
    protocol LowCardinality(String),
    verdict LowCardinality(String),
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
ORDER BY (cluster_id, observed_us, flow_id);

-- +goose Down
DROP TABLE IF EXISTS cargowatch_network_flows;
