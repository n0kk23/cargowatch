-- name: ListDetectionSettings :many
SELECT rule_id, CAST(argMax(enabled, version) AS Bool) AS current_enabled
FROM cargowatch_detection_settings FINAL
WHERE cluster_id = {cluster_id:String}
GROUP BY rule_id;

-- name: WriteDetectionSetting :exec
INSERT INTO cargowatch_detection_settings (cluster_id, rule_id, enabled, actor_id, version)
SELECT {cluster_id:String}, {rule_id:String}, {enabled:Bool}, {actor_id:String}, {version:UInt64};

-- name: CheckDetectionSettings :exec
SELECT cluster_id, rule_id, enabled, actor_id, changed_us, version FROM cargowatch_detection_settings LIMIT 0;
