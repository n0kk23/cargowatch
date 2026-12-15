-- name: FindKafkaReceipt :one
SELECT expires_us
FROM kafka_batch_receipts FINAL
WHERE cluster_id = sqlc.arg(cluster_id) AND batch_id = sqlc.arg(batch_id)
  AND processed = sqlc.arg(processed) AND expires_us > toUnixTimestamp64Micro(now64(6));

-- name: WriteKafkaReceipt :exec
INSERT INTO kafka_batch_receipts (cluster_id, batch_id, processed, expires_us) VALUES (?, ?, ?, ?);

-- name: CheckKafkaReceipts :exec
SELECT cluster_id, batch_id, processed, expires_us FROM kafka_batch_receipts LIMIT 0;
