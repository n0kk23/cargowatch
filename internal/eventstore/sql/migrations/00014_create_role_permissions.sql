-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS role_permissions
(
    role String,
    permissions String,
    actor_id String,
    changed_us Int64 DEFAULT toUnixTimestamp64Micro(now64(6)),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (role, version);
