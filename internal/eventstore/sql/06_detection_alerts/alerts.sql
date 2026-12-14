-- name: ListDetectionAlerts :many
SELECT cluster_id, source, rule_id, event_key, sequence
FROM cargowatch_detection_alerts FINAL
WHERE ({arg_rule:String} = '' OR rule_id = {arg_rule:String});

-- name: CheckDetectionAlerts :one
SELECT count() AS row_count
FROM (SELECT cluster_id, namespace, sequence FROM cargowatch_detection_alerts LIMIT 0);

-- name: ListClusterAlerts :many
SELECT cluster_id, event_time_us, source, rule_id, event_key, sequence
FROM cargowatch_detection_alerts FINAL
WHERE cluster_id = {arg_cluster:String}
  AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String})
  AND event_time_us >= {arg_from:Int64} AND event_time_us <= {arg_through:Int64}
  AND ({arg_rule:String} = '' OR rule_id = {arg_rule:String})
  AND (
    {has_cursor:UInt8} = 0
    OR event_time_us < {cursor_time:Int64}
    OR (event_time_us = {cursor_time:Int64} AND source < {cursor_source:String})
    OR (event_time_us = {cursor_time:Int64} AND source = {cursor_source:String} AND rule_id < {cursor_rule:String})
    OR (event_time_us = {cursor_time:Int64} AND source = {cursor_source:String}
        AND rule_id = {cursor_rule:String} AND event_key < {cursor_event_key:String})
  )
ORDER BY event_time_us DESC, source DESC, rule_id DESC, event_key DESC
LIMIT {page_limit:UInt64};

-- name: AlertExists :one
SELECT count() AS found
FROM (
    SELECT event_key
    FROM cargowatch_detection_alerts FINAL
    WHERE cluster_id = {arg_cluster:String}
      AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String})
      AND event_time_us = {arg_time:Int64}
      AND source = {arg_source:String} AND rule_id = {arg_rule:String} AND event_key = {arg_key:String}
    LIMIT 1
);

-- name: InsertLegacyDetectionAlert :exec
INSERT INTO cargowatch_detection_alerts (cluster_id, event_time_us, source, rule_id, event_key)
VALUES ({arg_cluster:String}, {arg_time:Int64}, {arg_source:String}, {arg_rule:String}, {arg_key:String});
