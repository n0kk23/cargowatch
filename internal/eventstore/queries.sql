-- name: ListEvents :many
SELECT payload
FROM cargo_audit_events FINAL
WHERE ({filter_cluster:String} = '' OR cluster_id = {filter_cluster:String})
  AND ({filter_actor:String} = '' OR actor = {filter_actor:String})
  AND ({filter_namespace:String} = '' OR namespace = {filter_namespace:String})
  AND ({filter_outcome:String} = '' OR outcome = {filter_outcome:String})
  AND ({filter_verb:String} = '' OR verb = {filter_verb:String})
  AND (
    {has_cursor:UInt8} = 0
    OR requested_us < {cursor_us:Int64}
    OR (requested_us = {cursor_us:Int64} AND cluster_id < {cursor_cluster:String})
    OR (requested_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND audit_id < {cursor_audit_id:String})
    OR (requested_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND audit_id = {cursor_audit_id:String} AND stage < {cursor_stage:String})
  )
ORDER BY requested_us DESC, cluster_id DESC, audit_id DESC, stage DESC
LIMIT {page_limit:UInt64};

-- name: CheckEvents :one
SELECT count() AS row_count FROM (SELECT payload FROM cargo_audit_events LIMIT 0);

-- name: ListRuntimeEvents :many
SELECT payload
FROM cargo_runtime_events FINAL
WHERE ({filter_cluster:String} = '' OR cluster_id = {filter_cluster:String})
  AND ({filter_namespace:String} = '' OR namespace = {filter_namespace:String})
  AND ({filter_pod:String} = '' OR pod = {filter_pod:String})
  AND ({filter_container:String} = '' OR container = {filter_container:String})
  AND ({filter_type:String} = '' OR event_type = {filter_type:String})
  AND ({filter_exec_id:String} = '' OR exec_id = {filter_exec_id:String})
  AND (
    {has_cursor:UInt8} = 0
    OR occurred_us < {cursor_us:Int64}
    OR (occurred_us = {cursor_us:Int64} AND cluster_id < {cursor_cluster:String})
    OR (occurred_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND node < {cursor_node:String})
    OR (occurred_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND node = {cursor_node:String} AND exec_id < {cursor_exec_id:String})
    OR (occurred_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND node = {cursor_node:String} AND exec_id = {cursor_exec_id:String} AND event_type < {cursor_type:String})
  )
ORDER BY occurred_us DESC, cluster_id DESC, node DESC, exec_id DESC, event_type DESC
LIMIT {page_limit:UInt64};

-- name: CheckRuntimeEvents :one
SELECT count() AS row_count FROM (SELECT payload FROM cargo_runtime_events LIMIT 0);

-- name: FindAccessEvent :one
SELECT payload
FROM cargo_audit_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND audit_id = {arg_audit_id:String}
ORDER BY requested_us DESC, stage ASC
LIMIT 1;

-- name: FindExecProcesses :many
SELECT payload
FROM cargo_runtime_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND namespace = {arg_namespace:String}
  AND pod = {arg_pod:String}
  AND ({arg_pod_uid:String} = '' OR JSONExtractString(payload, 'pod_uid') = {arg_pod_uid:String})
  AND ({arg_container:String} = '' OR container = {arg_container:String})
  AND event_type = 'process_exec'
  AND occurred_us >= {arg_from:Int64}
  AND occurred_us <= {arg_through:Int64}
ORDER BY occurred_us ASC, node ASC, exec_id ASC
LIMIT {arg_limit:UInt64};

-- name: CountCompetingExec :one
SELECT count() AS match_count
FROM (
    SELECT audit_id
    FROM cargo_audit_events FINAL
    WHERE cluster_id = {arg_cluster:String}
      AND namespace = {arg_namespace:String}
      AND audit_id != {arg_audit_id:String}
      AND outcome = 'accepted'
      AND verb IN ('get', 'create')
      AND JSONExtractString(payload, 'target', 'apiGroup') = ''
      AND JSONExtractString(payload, 'target', 'resource') = 'pods'
      AND JSONExtractString(payload, 'target', 'subresource') = 'exec'
      AND JSONExtractString(payload, 'target', 'name') = {arg_pod:String}
      AND ({arg_pod_uid:String} = '' OR JSONExtractString(payload, 'target', 'uid') = ''
           OR JSONExtractString(payload, 'target', 'uid') = {arg_pod_uid:String})
      AND ({arg_container:String} = '' OR JSONExtractString(payload, 'exec_container') = ''
           OR JSONExtractString(payload, 'exec_container') = {arg_container:String})
      AND requested_us >= {arg_from:Int64}
      AND requested_us <= {arg_through:Int64}
    LIMIT 1
);
