-- name: ListRuntimeEvents :many
SELECT payload
FROM cargowatch_cluster_runtime_events FINAL
WHERE cluster_id = {filter_cluster:String}
  AND occurred_us BETWEEN {from_us:Int64} AND {through_us:Int64}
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
SELECT count() AS row_count FROM (SELECT cluster_id, pod_uid FROM cargowatch_cluster_runtime_events LIMIT 0);

-- name: FindRuntimeEvents :many
SELECT payload
FROM cargowatch_cluster_runtime_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND occurred_us IN {times:Array(Int64)}
  AND has(arrayZip({times:Array(Int64)}, {nodes:Array(String)}, {exec_ids:Array(String)}, {types:Array(String)}),
          (occurred_us, node, exec_id, event_type));
