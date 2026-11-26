-- name: ListEvents :many
SELECT payload
FROM cargowatch_audit_events FINAL
WHERE organization_id = {organization_id:String}
  AND ({filter_cluster:String} = '' OR cluster_id = {filter_cluster:String})
  AND ({filter_actor:String} = '' OR actor = {filter_actor:String})
  AND ({filter_namespace:String} = '' OR namespace = {filter_namespace:String})
  AND ({filter_outcome:String} = '' OR outcome = {filter_outcome:String})
  AND ({filter_verb:String} = '' OR verb = {filter_verb:String})
  AND (
    {has_cursor:UInt8} = 0
    OR requested_us < {cursor_us:Int64}
    OR (requested_us = {cursor_us:Int64} AND cluster_id < {cursor_cluster:String})
    OR (requested_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND audit_id < {cursor_audit_id:String})
    OR (requested_us = {cursor_us:Int64} AND cluster_id = {cursor_cluster:String}
        AND audit_id = {cursor_audit_id:String} AND stage < {cursor_stage:String})
  )
ORDER BY requested_us DESC, cluster_id DESC, audit_id DESC, stage DESC
LIMIT {page_limit:UInt64};

-- name: CheckEvents :one
SELECT count() AS row_count FROM (SELECT organization_id FROM cargowatch_audit_events LIMIT 0);
