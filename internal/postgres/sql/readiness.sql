-- name: CheckRegistry :exec
SELECT organization.id, organization.version, organization.created_at, organization.updated_at,
       cluster.id, cluster.organization_id, cluster.is_enabled, cluster.version, cluster.created_at, cluster.updated_at,
       agent.id, agent.cluster_id, agent.is_enabled
FROM organizations AS organization
CROSS JOIN kubernetes_clusters AS cluster
CROSS JOIN ingest_agents AS agent
LIMIT 0;
