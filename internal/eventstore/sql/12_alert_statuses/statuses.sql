-- name: ListAlertStatuses :many
SELECT alert_digest, status, changed_us, actor FROM alert_statuses
WHERE cluster_id = {cluster_id:String}
  AND cluster_id IN (SELECT id FROM kubernetes_clusters WHERE NOT is_deleted)
  AND key IN (
      SELECT arrayJoin(arrayMap(digest -> concat({cluster_id:String}, ':', digest),
          splitByChar(',', {digests:String})))
  );

-- name: WriteAlertStatus :exec
INSERT INTO alert_statuses (key, cluster_id, alert_digest, status, changed_us, actor, version) VALUES (?, ?, ?, ?, ?, ?, ?);

-- name: CheckAlertStatuses :exec
SELECT status, changed_us, actor, version FROM alert_statuses LIMIT 0;
