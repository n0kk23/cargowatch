-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS kafka_batch_receipts
(
    cluster_id String,
    batch_id String,
    processed Bool,
    expires_us Int64
)
ENGINE = ReplacingMergeTree(expires_us)
ORDER BY (cluster_id, batch_id, processed)
-- Round expiry up for TTL so cleanup never removes a live row.
TTL toDateTime(fromUnixTimestamp64Micro(expires_us) + INTERVAL 1 SECOND);
