-- name: ListPodTimeline :many
SELECT timeline_us, timeline_source, timeline_id, timeline_node, timeline_kind, payload
FROM (
    SELECT requested_us AS timeline_us, 'kubernetes_audit' AS timeline_source,
           audit_id AS timeline_id, '' AS timeline_node, toString(stage) AS timeline_kind, payload
    FROM cargowatch_cluster_audit_events FINAL
    WHERE cluster_id = {arg_cluster:String} AND requested_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
      AND namespace = {arg_namespace:String}
      AND JSONExtractString(payload, 'target', 'apiGroup') = ''
      AND JSONExtractString(payload, 'target', 'resource') = 'pods'
      AND JSONExtractString(payload, 'target', 'name') = {arg_pod:String}
    UNION ALL
    SELECT occurred_us, 'tetragon', exec_id, toString(node), toString(event_type), payload
    FROM cargowatch_cluster_runtime_events FINAL
    WHERE cluster_id = {arg_cluster:String} AND occurred_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
      AND namespace = {arg_namespace:String} AND pod = {arg_pod:String}
    UNION ALL
    SELECT observed_us, 'hubble', flow_id, '', '', payload
    FROM cargowatch_network_flows FINAL
    WHERE cluster_id = {arg_cluster:String} AND observed_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
      AND (NOT {restrict_flow_namespace:Bool}
        OR (source_namespace = {arg_namespace:String} AND destination_namespace = {arg_namespace:String}))
      AND ((source_namespace = {arg_namespace:String} AND source_pod = {arg_pod:String})
        OR (destination_namespace = {arg_namespace:String} AND destination_pod = {arg_pod:String}))
    UNION ALL
    SELECT observed_us, 'pod_security', event_id, '', '', payload
    FROM cargowatch_pod_security_events FINAL
    WHERE cluster_id = {arg_cluster:String} AND observed_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
      AND namespace = {arg_namespace:String} AND JSONExtractString(payload, 'pod') = {arg_pod:String}
)
WHERE {has_cursor:UInt8} = 0
   OR timeline_us < {cursor_us:Int64}
   OR (timeline_us = {cursor_us:Int64} AND timeline_source < {cursor_source:String})
   OR (timeline_us = {cursor_us:Int64} AND timeline_source = {cursor_source:String}
       AND timeline_id < {cursor_id:String})
   OR (timeline_us = {cursor_us:Int64} AND timeline_source = {cursor_source:String}
       AND timeline_id = {cursor_id:String} AND timeline_node < {cursor_node:String})
   OR (timeline_us = {cursor_us:Int64} AND timeline_source = {cursor_source:String}
       AND timeline_id = {cursor_id:String} AND timeline_node = {cursor_node:String}
       AND timeline_kind < {cursor_kind:String})
ORDER BY timeline_us DESC, timeline_source DESC, timeline_id DESC, timeline_node DESC, timeline_kind DESC
LIMIT {page_limit:UInt64};
