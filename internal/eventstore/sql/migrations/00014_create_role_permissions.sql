-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS role_permissions
(
    role String,
    permissions String,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY role;
