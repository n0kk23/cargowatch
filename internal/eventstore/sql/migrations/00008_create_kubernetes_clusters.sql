-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS kubernetes_clusters
(
    id String,
    name String,
    is_enabled Bool,
    version Int64,
    created_us Int64,
    updated_us Int64,
    is_deleted Bool
)
ENGINE = ReplacingMergeTree(version)
ORDER BY id;
