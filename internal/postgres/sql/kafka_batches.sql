-- name: ClaimKafkaBatch :execrows
INSERT INTO kafka_batch_receipts (cluster_id, batch_id, processed, expires_at)
VALUES (sqlc.arg(cluster_id), sqlc.arg(batch_id), sqlc.arg(processed), 'infinity')
ON CONFLICT (cluster_id, batch_id, processed)
DO UPDATE SET expires_at = 'infinity'
WHERE kafka_batch_receipts.expires_at <= clock_timestamp();

-- name: ExpireKafkaBatchAt :exec
UPDATE kafka_batch_receipts
SET expires_at = clock_timestamp() + make_interval(secs => sqlc.arg(window_seconds)::double precision)
WHERE cluster_id = sqlc.arg(cluster_id)
  AND batch_id = sqlc.arg(batch_id)
  AND processed = sqlc.arg(processed);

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
