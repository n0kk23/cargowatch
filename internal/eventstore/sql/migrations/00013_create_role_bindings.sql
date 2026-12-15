-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS role_bindings
(
    issuer String,
    group_name String,
    role String,
    cluster_id String,
    namespace String,
    active Bool
)
ENGINE = ReplacingMergeTree
ORDER BY (issuer, group_name, role, cluster_id, namespace);
