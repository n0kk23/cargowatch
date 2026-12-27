-- name: ListCustomDetectionRules :many
SELECT rule_id, name, source, condition, enabled
FROM cargowatch_custom_detection_rules
WHERE cluster_id = sqlc.arg(cluster_id)
ORDER BY rule_id;

-- name: FindCustomDetectionRule :one
SELECT name
FROM cargowatch_custom_detection_rules
WHERE rule_id = toUUID({rule_id:String}) AND cluster_id = {cluster_id:String};

-- name: WriteCustomDetectionRule :exec
INSERT INTO cargowatch_custom_detection_rules (rule_id, cluster_id, name, source, condition, enabled)
VALUES (?, ?, ?, ?, ?, ?);

-- name: CheckCustomDetectionRules :exec
SELECT rule_id, name, source, condition, enabled FROM cargowatch_custom_detection_rules LIMIT 0;
