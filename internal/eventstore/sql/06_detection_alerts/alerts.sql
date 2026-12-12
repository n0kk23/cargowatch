-- name: ListDetectionAlerts :many
SELECT cluster_id, source, rule_id, event_key, sequence
FROM cargowatch_detection_alerts FINAL
WHERE ({arg_rule:String} = '' OR rule_id = {arg_rule:String});

-- name: InsertLegacyDetectionAlert :exec
INSERT INTO cargowatch_detection_alerts (cluster_id, event_time_us, source, rule_id, event_key)
VALUES ({arg_cluster:String}, {arg_time:Int64}, {arg_source:String}, {arg_rule:String}, {arg_key:String});
