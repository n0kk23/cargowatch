-- name: FindEnabledClusterOrganization :one
SELECT organization_id::text AS organization_id
FROM kubernetes_clusters
WHERE id = $1 AND enabled;
