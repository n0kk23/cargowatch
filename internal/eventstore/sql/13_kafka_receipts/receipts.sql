-- name: FindKafkaReceipt :one
SELECT expires_at
FROM kafka_receipts FINAL
WHERE cluster_id = sqlc.arg(cluster_id) AND batch_id = sqlc.arg(batch_id)
  AND processed = sqlc.arg(processed) AND expires_at > toUnixTimestamp64Micro(now64(6));

-- name: WriteKafkaReceipt :exec
INSERT INTO kafka_receipts (cluster_id, batch_id, processed, expires_at) VALUES (?, ?, ?, ?);

-- name: CheckKafkaReceipts :exec
SELECT cluster_id, batch_id, processed, expires_at FROM kafka_receipts LIMIT 0;
