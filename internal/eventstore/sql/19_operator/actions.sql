-- name: ListOperatorActions :many
SELECT version, changed_us, actor_id, action, cluster_id, namespace, group_name, role, permissions, rule_id, route_id, channel
FROM (
    SELECT version, changed_us, actor_id, CAST(if(active, 'role.grant', 'role.revoke') AS String) AS action,
           cluster_id, namespace, group_name, role, '' AS permissions, '' AS rule_id, '' AS route_id, '' AS channel
    FROM role_bindings FINAL
    UNION ALL
    SELECT version, changed_us, actor_id, 'role.permissions', '', '', '', role, permissions, '', '', ''
    FROM role_permissions FINAL
    UNION ALL
    SELECT version, changed_us, actor_id, if(enabled, 'rule.enable', 'rule.disable'),
           cluster_id, '', '', '', '', rule_id, '', ''
    FROM cargowatch_detection_settings FINAL
    UNION ALL
    SELECT version, changed_us, actor_id, if(deleted, 'route.delete', 'route.create'),
           cluster_id, namespace, '', '', '', rule_id, route_id, channel
    FROM cargowatch_alert_routes FINAL
)
WHERE ({arg_cluster:String} = '' OR cluster_id = {arg_cluster:String})
  AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String})
  AND ({arg_actor:String} = '' OR actor_id = {arg_actor:String})
  AND ({arg_action:String} = '' OR action = {arg_action:String})
  AND changed_us BETWEEN {arg_from:Int64} AND {arg_through:Int64}
  AND ({cursor_version:UInt64} = 0 OR changed_us < {cursor_us:Int64}
       OR (changed_us = {cursor_us:Int64} AND version < {cursor_version:UInt64}))
ORDER BY changed_us DESC, version DESC
LIMIT {page_limit:UInt64};
