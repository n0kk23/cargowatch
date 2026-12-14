-- +goose Up
CREATE TABLE kafka_batch_receipts (
    cluster_id uuid NOT NULL,
    batch_id uuid NOT NULL,
    processed boolean NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (cluster_id, batch_id, processed)
);

CREATE INDEX kafka_batch_receipts_expires_at_idx ON kafka_batch_receipts (expires_at);

-- +goose Down
DROP TABLE kafka_batch_receipts;
