-- name: ClaimKafkaBatch :execrows
INSERT INTO kafka_batch_receipts (cluster_id, batch_id, processed, owner_id, expires_at)
VALUES (
    sqlc.arg(cluster_id), sqlc.arg(batch_id), sqlc.arg(processed), sqlc.arg(owner_id)::uuid,
    clock_timestamp() + make_interval(secs => sqlc.arg(lease_seconds)::double precision)
)
ON CONFLICT (cluster_id, batch_id, processed)
DO UPDATE SET owner_id = EXCLUDED.owner_id, expires_at = EXCLUDED.expires_at
WHERE kafka_batch_receipts.expires_at <= clock_timestamp();

-- name: KafkaBatchConfirmed :one
SELECT owner_id IS NULL AND expires_at > clock_timestamp() AS confirmed
FROM kafka_batch_receipts
WHERE cluster_id = sqlc.arg(cluster_id) AND batch_id = sqlc.arg(batch_id)
  AND processed = sqlc.arg(processed);

-- name: ConfirmKafkaBatch :execrows
UPDATE kafka_batch_receipts
SET owner_id = NULL, expires_at = clock_timestamp() + make_interval(secs => sqlc.arg(window_seconds)::double precision)
WHERE cluster_id = sqlc.arg(cluster_id)
  AND batch_id = sqlc.arg(batch_id)
  AND processed = sqlc.arg(processed)
  AND owner_id = sqlc.arg(owner_id)::uuid;

-- name: ReleaseKafkaBatch :exec
DELETE FROM kafka_batch_receipts
WHERE cluster_id = sqlc.arg(cluster_id) AND batch_id = sqlc.arg(batch_id)
  AND processed = sqlc.arg(processed) AND owner_id = sqlc.arg(owner_id)::uuid;

-- name: PruneExpiredKafkaBatches :execrows
DELETE FROM kafka_batch_receipts
WHERE (cluster_id, batch_id, processed) IN (
    SELECT cluster_id, batch_id, processed
    FROM kafka_batch_receipts
    WHERE expires_at <= statement_timestamp()
    ORDER BY expires_at
    LIMIT sqlc.arg(batch_limit)
    FOR UPDATE SKIP LOCKED
);
