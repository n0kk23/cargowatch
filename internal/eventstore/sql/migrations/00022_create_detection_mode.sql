-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_detection_mode
(
    id UInt8,
    enabled Bool
)
ENGINE = KeeperMap(concat('/', currentDatabase(), '/detection_mode'))
PRIMARY KEY id;
