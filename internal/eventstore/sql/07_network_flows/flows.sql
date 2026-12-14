-- name: ListNetworkFlows :many
SELECT payload
FROM cargowatch_network_flows FINAL
WHERE cluster_id = {cluster_id:String}
  AND observed_us BETWEEN {from_us:Int64} AND {through_us:Int64}
  AND ({filter_verdict:String} = '' OR verdict = {filter_verdict:String})
  AND ({filter_protocol:String} = '' OR protocol = {filter_protocol:String})
  AND (NOT {within_namespace:Bool}
    OR (source_namespace = {filter_namespace:String} AND destination_namespace = {filter_namespace:String}))
  AND (
    (({filter_namespace:String} = '' OR source_namespace = {filter_namespace:String})
      AND ({filter_pod:String} = '' OR source_pod = {filter_pod:String}))
    OR (({filter_namespace:String} = '' OR destination_namespace = {filter_namespace:String})
      AND ({filter_pod:String} = '' OR destination_pod = {filter_pod:String}))
  )
  AND ({has_cursor:UInt8} = 0 OR observed_us < {cursor_us:Int64}
    OR (observed_us = {cursor_us:Int64} AND flow_id < {cursor_id:String}))
ORDER BY observed_us DESC, flow_id DESC
LIMIT {page_limit:UInt64};

-- name: CheckNetworkFlows :one
SELECT count() AS row_count FROM (SELECT cluster_id FROM cargowatch_network_flows LIMIT 0);

-- name: FindFlowEvents :many
SELECT payload
FROM cargowatch_network_flows FINAL
WHERE cluster_id = {arg_cluster:String}
  AND observed_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
  AND flow_id IN {arg_ids:Array(String)}
  AND has(arrayZip({arg_times:Array(Int64)}, {arg_ids:Array(String)}), (observed_us, flow_id));
