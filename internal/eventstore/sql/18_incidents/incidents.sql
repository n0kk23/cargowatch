-- name: CheckIncidents :exec
SELECT revision, summary FROM incidents LIMIT 0;

-- name: CheckIncidentChanges :exec
SELECT revision, parent, payload FROM incident_changes LIMIT 0;

-- name: CreateIncident :exec
INSERT INTO incidents (key, cluster_id, namespace, incident_id, revision, updated_us, status, severity, assignee, title, summary)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: AppendIncidentChange :exec
INSERT INTO incident_changes (cluster_id, incident_id, revision, parent, payload) VALUES (?, ?, ?, ?, ?);

-- name: GetIncident :one
SELECT revision, summary FROM incidents
WHERE key = {arg_key:String} AND cluster_id = {arg_cluster:String}
  AND cluster_id IN (SELECT id FROM kubernetes_clusters WHERE NOT is_deleted)
  AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String});

-- name: ListIncidentChanges :many
SELECT revision, parent, payload FROM incident_changes
WHERE cluster_id = {arg_cluster:String} AND incident_id = {arg_id:String};

-- name: ListIncidents :many
SELECT summary FROM incidents
WHERE cluster_id = {arg_cluster:String}
  AND cluster_id IN (SELECT id FROM kubernetes_clusters WHERE NOT is_deleted)
  AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String})
  AND ({arg_status:String} = '' OR status = {arg_status:String})
  AND ({arg_severity:String} = '' OR severity = {arg_severity:String})
  AND ({arg_assignee:String} = '' OR assignee = {arg_assignee:String})
  AND positionCaseInsensitiveUTF8(title, {search:String}) > 0
  AND ({cursor_id:String} = '' OR updated_us < {cursor_us:Int64}
       OR (updated_us = {cursor_us:Int64} AND incident_id < {cursor_id:String}))
ORDER BY updated_us DESC, incident_id DESC
LIMIT {page_limit:UInt64};

-- name: IncidentAlerts :many
SELECT event_time_us, source, rule_id, event_key, sequence
FROM cargowatch_detection_alerts FINAL
WHERE cluster_id = {arg_cluster:String} AND namespace = {arg_namespace:String}
  AND event_time_us IN {times:Array(Int64)}
  AND has(arrayZip({times:Array(Int64)}, {sources:Array(String)}, {rules:Array(String)}, {keys:Array(String)}),
          (event_time_us, source, rule_id, event_key))
ORDER BY event_time_us, source, rule_id, event_key;
