-- name: CheckRegistry :exec
SELECT cluster.id, cluster.name, cluster.is_enabled, cluster.version, cluster.created_at,
       cluster.updated_at, cluster.first_ready_at, agent.id, agent.cluster_id, agent.is_enabled,
       report.node_name, report.source, report.agent_version, report.reported_at
FROM kubernetes_clusters AS cluster
CROSS JOIN ingest_agents AS agent
LEFT JOIN ingest_agent_sources AS report ON report.agent_id = agent.id
LIMIT 0;
