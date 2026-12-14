-- name: StartUserSession :exec
WITH current_user_row AS (
    INSERT INTO users (issuer, subject, email, email_verified, name)
    VALUES (sqlc.arg(issuer), sqlc.arg(subject), sqlc.arg(email), sqlc.arg(email_verified), sqlc.arg(name))
    ON CONFLICT (issuer, subject) DO UPDATE SET
        email = EXCLUDED.email,
        email_verified = EXCLUDED.email_verified,
        name = EXCLUDED.name
    RETURNING id
), expired_sessions AS (
    DELETE FROM user_sessions
    WHERE user_id = (SELECT id FROM current_user_row) AND expires_at <= CURRENT_TIMESTAMP
)
INSERT INTO user_sessions (token_hash, user_id, expires_at, groups)
SELECT sqlc.arg(token_hash), id, CURRENT_TIMESTAMP + sqlc.arg(lifetime_seconds)::bigint * INTERVAL '1 second', sqlc.arg(groups)::jsonb
FROM current_user_row;

-- name: FindSessionProfile :one
-- Groups belong to the session; their grants are resolved against current bindings.
SELECT users.id, users.email, users.email_verified, users.name,
       COALESCE((
           SELECT jsonb_agg(jsonb_build_object('role', binding.role, 'clusterId', binding.cluster_id, 'namespace', binding.namespace))
           FROM role_bindings AS binding
           WHERE binding.issuer = users.issuer
             AND jsonb_exists(user_sessions.groups, binding.group_name)
       ), '[]'::jsonb)::jsonb AS grants,
       COALESCE((SELECT jsonb_object_agg(role, permissions) FROM role_permissions), '{}'::jsonb)::jsonb AS permissions,
       CASE
           WHEN users.issuer = sqlc.arg(issuer)::text AND sqlc.arg(admin_group)::text <> ''
             AND jsonb_exists(user_sessions.groups, sqlc.arg(admin_group)::text)
           THEN true
           ELSE false
       END AS configured_admin
FROM users JOIN user_sessions ON user_sessions.user_id = users.id
WHERE user_sessions.token_hash = sqlc.arg(token_hash) AND user_sessions.expires_at > CURRENT_TIMESTAMP
  AND (sqlc.arg(issuer)::text = '' OR users.issuer = sqlc.arg(issuer)::text);

-- name: EndUserSession :exec
DELETE FROM user_sessions WHERE token_hash = $1;

-- name: CheckAccounts :exec
SELECT users.id, users.issuer, users.subject, users.email, users.email_verified, users.name,
       user_sessions.token_hash, user_sessions.user_id, user_sessions.expires_at, user_sessions.groups,
       role_bindings.namespace, role_permissions.permissions
FROM users CROSS JOIN user_sessions CROSS JOIN role_bindings CROSS JOIN role_permissions
LIMIT 0;

-- name: GrantRole :exec
INSERT INTO role_bindings (issuer, group_name, role, cluster_id, namespace)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (issuer, group_name, role, cluster_id, namespace) DO NOTHING;

-- name: RevokeRole :exec
DELETE FROM role_bindings
WHERE issuer = $1 AND group_name = $2 AND role = $3
  AND cluster_id IS NOT DISTINCT FROM sqlc.narg(cluster_id)::uuid
  AND namespace = sqlc.arg(namespace);

-- name: ListRoleBindings :many
SELECT group_name, role, cluster_id, namespace
FROM role_bindings
WHERE issuer = $1
ORDER BY group_name, role, cluster_id, namespace;

-- name: ListRolePermissions :many
SELECT role, permissions FROM role_permissions ORDER BY role;

-- name: ReplaceRolePermissions :exec
INSERT INTO role_permissions (role, permissions) VALUES ($1, $2)
ON CONFLICT (role) DO UPDATE SET permissions = EXCLUDED.permissions;
