-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS role_bindings
(
    issuer String,
    group_name String,
    role String,
    cluster_id String,
    namespace String,
    active Bool,
    actor_id String,
    changed_us Int64 DEFAULT toUnixTimestamp64Micro(now64(6)),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (issuer, group_name, role, cluster_id, namespace, version);
