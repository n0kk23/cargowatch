-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_alert_deliveries
(
    alert_id String
)
ENGINE = ReplacingMergeTree
ORDER BY alert_id;
