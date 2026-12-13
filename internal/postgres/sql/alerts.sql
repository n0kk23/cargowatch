-- name: ListAlertStatuses :many
SELECT alert_digest, acknowledged_at, acknowledged_by, resolved_at, resolved_by
FROM alert_statuses
WHERE cluster_id = $1 AND alert_digest = ANY(string_to_array(sqlc.arg(digests)::text, ','));

-- name: AcknowledgeAlert :one
INSERT INTO alert_statuses (cluster_id, alert_digest, acknowledged_by)
VALUES ($1, $2, $3)
ON CONFLICT (cluster_id, alert_digest) DO NOTHING
RETURNING acknowledged_at, acknowledged_by;

-- name: ResolveAlert :one
UPDATE alert_statuses
SET resolved_at = statement_timestamp(), resolved_by = $3
WHERE cluster_id = $1 AND alert_digest = $2 AND resolved_at IS NULL
RETURNING statement_timestamp() AS changed_at, resolved_by;
