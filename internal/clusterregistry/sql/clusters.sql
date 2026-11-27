-- name: FindEnabledClusterOrganization :one
SELECT organization_id::text AS organization_id
FROM kubernetes_clusters
WHERE id = $1 AND enabled;

-- name: CreateOrganization :execrows
INSERT INTO organizations (id) VALUES ($1)
ON CONFLICT (id) DO NOTHING;

-- name: CreateCluster :execrows
INSERT INTO kubernetes_clusters (id, organization_id) VALUES ($1, $2)
ON CONFLICT (id) DO NOTHING;
