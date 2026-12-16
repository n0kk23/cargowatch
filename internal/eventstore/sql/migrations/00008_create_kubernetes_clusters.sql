-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS kubernetes_clusters
(
    id String,
    name String,
    is_enabled Bool,
    version Int64,
    created_at DateTime('UTC'),
    updated_at DateTime('UTC'),
    is_deleted Bool
)
ENGINE = KeeperMap(concat('/', currentDatabase(), '/kubernetes_clusters'))
PRIMARY KEY id;
