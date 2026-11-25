-- name: ListImageClusters :many
SELECT id::text AS id, organization_id::text AS organization_id, kubeconfig_path
FROM kubernetes_clusters
WHERE enabled AND kubeconfig_path <> ''
ORDER BY id;

-- name: IsClusterEnabled :one
SELECT EXISTS (SELECT 1 FROM kubernetes_clusters WHERE id = $1 AND enabled);
