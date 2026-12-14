-- +goose NO TRANSACTION
-- +goose Up
ALTER TABLE cargowatch_detection_alerts ADD COLUMN IF NOT EXISTS namespace String DEFAULT '';

-- +goose Down
ALTER TABLE cargowatch_detection_alerts DROP COLUMN IF EXISTS namespace;
