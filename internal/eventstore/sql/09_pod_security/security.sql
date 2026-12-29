-- name: ListPodSecurityEvents :many
SELECT payload
FROM cargowatch_pod_security_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND observed_us BETWEEN {from_us:Int64} AND {through_us:Int64}
  AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String})
  AND ({arg_pod_uid:String} = '' OR pod_uid = {arg_pod_uid:String})
  AND ({has_cursor:UInt8} = 0
       OR observed_us < {cursor_us:Int64}
       OR (observed_us = {cursor_us:Int64} AND event_id < {cursor_id:String}))
ORDER BY observed_us DESC, event_id DESC
LIMIT {page_limit:UInt64};

-- name: CheckPodSecurityEvents :one
SELECT count() AS row_count FROM (SELECT cluster_id FROM cargowatch_pod_security_events LIMIT 0);

-- name: FindPodSecurityEvents :many
SELECT payload
FROM cargowatch_pod_security_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND observed_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
  AND event_id IN {arg_ids:Array(String)}
  AND has(arrayZip({arg_times:Array(Int64)}, {arg_ids:Array(String)}), (observed_us, event_id));
