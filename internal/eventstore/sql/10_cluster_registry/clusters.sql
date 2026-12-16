-- name: FindCluster :one
SELECT id, name, is_enabled, version, created_at, updated_at
FROM kubernetes_clusters
WHERE id = sqlc.arg(cluster_id) AND NOT is_deleted;

-- name: ListClusters :many
SELECT id, name, is_enabled, version, created_at, updated_at
FROM kubernetes_clusters
WHERE NOT is_deleted
ORDER BY id;

-- name: CreateCluster :exec
INSERT INTO kubernetes_clusters (id, name, is_enabled, version, created_at, updated_at, is_deleted)
VALUES (?, ?, ?, ?, ?, ?, false);

-- name: ListSourceProgress :many
SELECT cluster_id, source, processed_us
FROM ingest_source_progress FINAL
ORDER BY cluster_id, source;

-- name: RecordSourceProgress :exec
INSERT INTO ingest_source_progress (cluster_id, source, processed_us)
SELECT id, CAST(sqlc.arg(source) AS String), toUnixTimestamp64Micro(now64(6))
FROM kubernetes_clusters
WHERE id = sqlc.arg(cluster_id) AND NOT is_deleted;

-- name: CheckRegistry :exec
SELECT kubernetes_clusters.created_at, kubernetes_clusters.updated_at, ingest_agents.version, ingest_agent_sources.report, ingest_source_progress.processed_us
FROM kubernetes_clusters CROSS JOIN ingest_agents CROSS JOIN ingest_agent_sources CROSS JOIN ingest_source_progress
LIMIT 0;
