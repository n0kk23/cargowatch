-- name: ListDeploymentChanges :many
SELECT payload
FROM cargowatch_deployment_changes FINAL
WHERE cluster_id = {cluster_id:String}
  AND namespace = {namespace:String}
  AND deployment = {deployment:String}
  AND (
    {has_cursor:UInt8} = 0
    OR created_us < {cursor_created_us:Int64}
    OR (created_us = {cursor_created_us:Int64} AND deployment_uid < {cursor_deployment_uid:String})
    OR (created_us = {cursor_created_us:Int64} AND deployment_uid = {cursor_deployment_uid:String}
        AND generation < {cursor_generation:Int64})
    OR (created_us = {cursor_created_us:Int64} AND deployment_uid = {cursor_deployment_uid:String}
        AND generation = {cursor_generation:Int64} AND previous_generation < {cursor_previous_generation:Int64})
  )
ORDER BY created_us DESC, deployment_uid DESC, generation DESC, previous_generation DESC
LIMIT {page_limit:UInt64};

-- name: CheckDeploymentChanges :one
SELECT count() AS row_count FROM (SELECT cluster_id FROM cargowatch_deployment_changes LIMIT 0);
