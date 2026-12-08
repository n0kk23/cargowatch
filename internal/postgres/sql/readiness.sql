-- name: CheckRegistry :exec
SELECT cluster.id, cluster.is_enabled, cluster.version, cluster.created_at, cluster.updated_at,
       agent.id, agent.cluster_id, agent.is_enabled
FROM kubernetes_clusters AS cluster
CROSS JOIN ingest_agents AS agent
LIMIT 0;
