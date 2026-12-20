-- name: StartUserSession :exec
INSERT INTO user_sessions (token_hash, user_id, issuer, email, email_verified, name, groups, expires_us, revoked)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, false);

-- name: FindUserSession :one
SELECT user_id, issuer, email, email_verified, name, groups
FROM user_sessions FINAL
WHERE token_hash = sqlc.arg(token_hash) AND NOT revoked AND expires_us > toUnixTimestamp64Micro(now64(6));

-- name: EndUserSession :exec
INSERT INTO user_sessions (token_hash, user_id, issuer, email, email_verified, name, groups, expires_us, revoked)
SELECT token_hash, user_id, issuer, email, email_verified, name, groups, expires_us, true
FROM user_sessions FINAL
WHERE token_hash = sqlc.arg(token_hash) AND NOT revoked AND expires_us > toUnixTimestamp64Micro(now64(6));

-- name: ListRoleBindings :many
SELECT group_name, role, cluster_id, namespace
FROM role_bindings FINAL
WHERE issuer = sqlc.arg(issuer)
  AND (cluster_id = '' OR cluster_id IN (
      SELECT id FROM kubernetes_clusters WHERE NOT is_deleted
  ))
GROUP BY group_name, role, cluster_id, namespace
HAVING argMax(active, version)
ORDER BY group_name, role, cluster_id, namespace;

-- name: WriteRoleBinding :exec
INSERT INTO role_bindings (issuer, group_name, role, cluster_id, namespace, active, actor_id, version) VALUES (?, ?, ?, ?, ?, ?, ?, ?);

-- name: ListRolePermissions :many
SELECT role, CAST(argMax(permissions, version) AS String) AS current_permissions
FROM role_permissions FINAL GROUP BY role ORDER BY role;

-- name: ReplaceRolePermissions :exec
INSERT INTO role_permissions (role, permissions, actor_id, version) VALUES (?, ?, ?, ?);

-- name: CheckAccounts :exec
SELECT user_sessions.groups, user_sessions.version, role_bindings.namespace, role_bindings.version, role_bindings.actor_id, role_bindings.changed_us,
       role_permissions.permissions, role_permissions.version, role_permissions.actor_id, role_permissions.changed_us
FROM user_sessions CROSS JOIN role_bindings CROSS JOIN role_permissions
LIMIT 0;
