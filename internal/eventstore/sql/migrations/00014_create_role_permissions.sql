-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS role_permissions
(
    role String,
    permissions String
)
ENGINE = ReplacingMergeTree
ORDER BY role;
