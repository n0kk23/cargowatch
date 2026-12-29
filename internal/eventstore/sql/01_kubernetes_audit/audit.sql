-- name: ListEvents :many
SELECT payload
FROM cargowatch_cluster_audit_events FINAL
WHERE cluster_id = {filter_cluster:String}
  AND requested_us BETWEEN {from_us:Int64} AND {through_us:Int64}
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
SELECT count() AS row_count FROM (SELECT cluster_id, exec_pod, exec_pod_uid, exec_container, exec_observed_us
    FROM cargowatch_cluster_audit_events LIMIT 0);

-- name: FindAuditEvents :many
SELECT payload
FROM cargowatch_cluster_audit_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND requested_us >= {arg_from:Int64} AND requested_us <= {arg_through:Int64}
  AND audit_id IN {arg_ids:Array(String)}
  AND has(arrayZip({arg_times:Array(Int64)}, {arg_ids:Array(String)}, {arg_stages:Array(String)}), (requested_us, audit_id, stage));
