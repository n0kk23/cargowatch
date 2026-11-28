-- name: FindEnabledAgentScope :one
SELECT cluster.organization_id, cluster.id AS cluster_id
FROM ingest_agents AS agent
JOIN kubernetes_clusters AS cluster ON cluster.id = agent.cluster_id
WHERE agent.id = $1 AND agent.is_enabled AND cluster.is_enabled;
