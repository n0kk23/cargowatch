-- name: LatestRoleBindingVersion :one
SELECT CAST(max(version) AS UInt64) AS version FROM role_bindings;
