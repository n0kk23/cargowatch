-- name: IsClusterEnabled :one
SELECT EXISTS(SELECT 1 FROM kubernetes_clusters WHERE id = $1 AND is_enabled) AS enabled;

-- name: CreateCluster :one
INSERT INTO kubernetes_clusters DEFAULT VALUES
RETURNING id, is_enabled, version, created_at, updated_at;

-- name: ListClusters :many
SELECT id, is_enabled, version, created_at, updated_at
FROM kubernetes_clusters
ORDER BY id;

-- name: SetClusterEnabled :one
WITH updated AS (
    UPDATE kubernetes_clusters
    SET is_enabled = sqlc.arg(is_enabled),
        updated_at = CURRENT_TIMESTAMP,
        version = kubernetes_clusters.version + 1
    WHERE kubernetes_clusters.id = sqlc.arg(id)
      AND kubernetes_clusters.version = sqlc.arg(expected_version)
    RETURNING kubernetes_clusters.id
)
SELECT EXISTS(SELECT 1 FROM updated) AS applied,
       EXISTS(
           SELECT 1 FROM kubernetes_clusters AS cluster
           WHERE cluster.id = sqlc.arg(id)
       ) AS found;
