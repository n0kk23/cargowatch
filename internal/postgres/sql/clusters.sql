-- name: IsClusterEnabled :one
SELECT EXISTS(SELECT 1 FROM kubernetes_clusters WHERE id = $1 AND is_enabled) AS enabled;

-- name: CreateCluster :one
INSERT INTO kubernetes_clusters (name) VALUES ($1)
RETURNING id, name, is_enabled, version, created_at, updated_at, first_ready_at;

-- name: DeleteCluster :execrows
-- Foreign keys cascade to agent registrations, Ready reports, and cluster role bindings.
DELETE FROM kubernetes_clusters WHERE id = $1;

-- name: ListClusters :many
SELECT cluster.id, cluster.name, cluster.is_enabled, cluster.version,
       cluster.created_at, cluster.updated_at, cluster.first_ready_at, cluster.last_processed_batch_at,
       report.agent_id, report.node_name, report.source, report.agent_version, report.reported_at,
       report.report_interval_seconds
FROM kubernetes_clusters AS cluster
LEFT JOIN ingest_agents AS agent ON agent.cluster_id = cluster.id AND agent.is_enabled
LEFT JOIN ingest_agent_sources AS report ON report.agent_id = agent.id
ORDER BY cluster.id, report.agent_id, report.node_name, report.source;

-- name: RecordProcessedBatch :exec
UPDATE kubernetes_clusters
SET last_processed_batch_at = GREATEST(last_processed_batch_at, statement_timestamp())
WHERE id = $1;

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
