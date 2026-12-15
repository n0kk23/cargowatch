-- name: ListAlertStatuses :many
SELECT alert_digest, status, changed_us, actor FROM alert_statuses FINAL
WHERE cluster_id = sqlc.arg(cluster_id)
  AND cluster_id IN (SELECT id FROM kubernetes_clusters FINAL WHERE NOT is_deleted)
  AND has(splitByChar(',', CAST(sqlc.arg(digests) AS String)), alert_digest);

-- name: WriteAlertStatus :exec
INSERT INTO alert_statuses (cluster_id, alert_digest, status, changed_us, actor, version) VALUES (?, ?, ?, ?, ?, ?);

-- name: CheckAlertStatuses :exec
SELECT status, changed_us, actor, version FROM alert_statuses LIMIT 0;
