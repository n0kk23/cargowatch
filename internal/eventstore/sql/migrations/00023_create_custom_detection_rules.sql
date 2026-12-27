-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_custom_detection_rules
(
    cluster_id String,
    rule_id UUID,
    name String,
    source String,
    condition String,
    enabled Bool
)
ENGINE = KeeperMap(concat('/', currentDatabase(), '/custom_detection_rules'))
PRIMARY KEY rule_id;
