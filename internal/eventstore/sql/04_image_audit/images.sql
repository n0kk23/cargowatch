-- name: ListImageEvents :many
SELECT payload
FROM cargowatch_cluster_image_observations FINAL
WHERE ({filter_cluster:String} = '' OR cluster_id = {filter_cluster:String})
  AND ({filter_namespace:String} = '' OR JSONExtractString(payload, 'namespace') = {filter_namespace:String})
  AND ({filter_node:String} = '' OR node = {filter_node:String})
  AND ({filter_pod_uid:String} = '' OR pod_uid = {filter_pod_uid:String})
  AND ({filter_image_id:String} = '' OR image_id = {filter_image_id:String})
  AND ({filter_kind:String} = '' OR event_kind = {filter_kind:String})
  AND (
    {has_cursor:UInt8} = 0
    OR occurred_us < {cursor_us:Int64}
    OR (occurred_us = {cursor_us:Int64} AND cluster_id < {cursor_cluster:String})
    OR (occurred_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND node < {cursor_node:String})
    OR (occurred_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND node = {cursor_node:String} AND source < {cursor_source:String})
    OR (occurred_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND node = {cursor_node:String} AND source = {cursor_source:String} AND event_id < {cursor_id:String})
  )
ORDER BY occurred_us DESC, cluster_id DESC, node DESC, source DESC, event_id DESC
LIMIT {page_limit:UInt64}
SETTINGS optimize_move_to_prewhere_if_final = 0;

-- name: CheckImageEvents :one
SELECT count() AS row_count FROM (SELECT cluster_id FROM cargowatch_cluster_image_observations LIMIT 0);
