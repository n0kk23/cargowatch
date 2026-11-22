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
