-- name: FindEnabledClusterOrganization :one
SELECT organization_id::text AS organization_id
FROM kubernetes_clusters
WHERE id = $1 AND is_enabled;

-- name: FindClusterOrganization :one
SELECT organization_id
FROM kubernetes_clusters
WHERE id = $1;

-- name: CreateOrganization :one
INSERT INTO organizations DEFAULT VALUES
RETURNING id, version, created_at, updated_at;

-- name: CreateCluster :one
INSERT INTO kubernetes_clusters (organization_id) VALUES ($1)
RETURNING id, organization_id, is_enabled, version, created_at, updated_at;

-- name: ListClusters :many
SELECT id, organization_id, is_enabled, version, created_at, updated_at
FROM kubernetes_clusters
WHERE organization_id = $1
ORDER BY id;

-- name: SetClusterEnabled :one
WITH updated AS (
    UPDATE kubernetes_clusters
    SET is_enabled = sqlc.arg(is_enabled),
        updated_at = CURRENT_TIMESTAMP,
        version = kubernetes_clusters.version + 1
    WHERE kubernetes_clusters.organization_id = sqlc.arg(organization_id)
      AND kubernetes_clusters.id = sqlc.arg(id)
      AND kubernetes_clusters.version = sqlc.arg(expected_version)
    RETURNING kubernetes_clusters.id
)
SELECT EXISTS(SELECT 1 FROM updated) AS applied,
       EXISTS(
           SELECT 1 FROM kubernetes_clusters AS cluster
           WHERE cluster.organization_id = sqlc.arg(organization_id) AND cluster.id = sqlc.arg(id)
       ) AS found;
