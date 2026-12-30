-- +goose NO TRANSACTION
-- +goose Up
ALTER TABLE user_sessions RENAME COLUMN IF EXISTS expires_us TO expires_at;

-- ClickHouse forbids renaming a ReplacingMergeTree version column in place.
CREATE TABLE IF NOT EXISTS kafka_receipts
(
    cluster_id String,
    batch_id String,
    processed Bool,
    expires_at Int64
)
ENGINE = ReplacingMergeTree(expires_at)
ORDER BY (cluster_id, batch_id, processed)
-- Round expiry up for TTL so cleanup never removes a live row.
TTL toDateTime(fromUnixTimestamp64Micro(expires_at) + INTERVAL 1 SECOND);

-- Supply an empty source if the migration already copied and dropped the old table.
CREATE TABLE IF NOT EXISTS kafka_batch_receipts
(
    cluster_id String,
    batch_id String,
    processed Bool,
    expires_us Int64
)
ENGINE = Null;

INSERT INTO kafka_receipts (cluster_id, batch_id, processed, expires_at)
SELECT cluster_id, batch_id, processed, expires_us
FROM kafka_batch_receipts
WHERE expires_us > toUnixTimestamp64Micro(now64(6));

DROP TABLE IF EXISTS kafka_batch_receipts;
