-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_alert_routes
(
    cluster_id String,
    namespace String,
    route_id String,
    rule_id String,
    channel String,
    from_us Int64,
    deleted Bool,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (cluster_id, namespace, route_id);
