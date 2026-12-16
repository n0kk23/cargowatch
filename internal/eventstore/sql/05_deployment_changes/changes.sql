-- name: ListDeploymentChanges :many
SELECT payload
FROM cargowatch_deployment_changes FINAL
WHERE cluster_id = {cluster_id:String}
  AND namespace = {namespace:String}
  AND deployment = {deployment:String}
  AND (
    {has_cursor:UInt8} = 0
    OR created_at < parseDateTime64BestEffort({cursor_created_at:String}, 9, 'UTC')
    OR (created_at = parseDateTime64BestEffort({cursor_created_at:String}, 9, 'UTC') AND deployment_uid < {cursor_deployment_uid:String})
    OR (created_at = parseDateTime64BestEffort({cursor_created_at:String}, 9, 'UTC') AND deployment_uid = {cursor_deployment_uid:String}
        AND generation < {cursor_generation:Int64})
    OR (created_at = parseDateTime64BestEffort({cursor_created_at:String}, 9, 'UTC') AND deployment_uid = {cursor_deployment_uid:String}
        AND generation = {cursor_generation:Int64} AND previous_generation < {cursor_previous_generation:Int64})
  )
ORDER BY created_at DESC, deployment_uid DESC, generation DESC, previous_generation DESC
LIMIT {page_limit:UInt64};

-- name: CheckDeploymentChanges :one
SELECT count() AS row_count FROM (SELECT cluster_id, created_at FROM cargowatch_deployment_changes LIMIT 0);
