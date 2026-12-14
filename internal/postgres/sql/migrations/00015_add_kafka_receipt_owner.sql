-- +goose Up
ALTER TABLE kafka_batch_receipts ADD COLUMN owner_id uuid;

-- +goose Down
-- In-progress claims cannot be represented as receipts by the previous schema.
DELETE FROM kafka_batch_receipts WHERE owner_id IS NOT NULL;
ALTER TABLE kafka_batch_receipts DROP COLUMN owner_id;
