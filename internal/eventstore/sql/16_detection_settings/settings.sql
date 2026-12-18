-- name: ListDetectionSettings :many
SELECT rule_id, enabled
FROM cargowatch_detection_settings FINAL
WHERE cluster_id = {cluster_id:String};

-- name: WriteDetectionSetting :exec
INSERT INTO cargowatch_detection_settings (cluster_id, rule_id, enabled, version)
SELECT {cluster_id:String}, {rule_id:String}, {enabled:Bool}, {version:UInt64};

-- name: CheckDetectionSettings :exec
SELECT cluster_id, rule_id, enabled, version FROM cargowatch_detection_settings LIMIT 0;
