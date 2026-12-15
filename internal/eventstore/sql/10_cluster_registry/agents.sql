-- name: FindAgentCluster :one
SELECT cluster_id FROM ingest_agents FINAL WHERE agent_id = sqlc.arg(agent_id);

-- name: WriteAgent :exec
INSERT INTO ingest_agents (agent_id, cluster_id, is_enabled, version) VALUES (?, ?, ?, ?);

-- name: FindFirstReady :one
SELECT first_reported_us FROM ingest_agent_sources FINAL
WHERE cluster_id = sqlc.arg(cluster_id) AND agent_id = sqlc.arg(agent_id)
  AND node_name = sqlc.arg(node_name) AND source = sqlc.arg(source);

-- name: WriteReady :exec
INSERT INTO ingest_agent_sources
    (cluster_id, agent_id, node_name, source, agent_version, first_reported_us, reported_us, report_interval_seconds, version)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: ListReadyReports :many
SELECT cluster_id, agent_id, node_name, source, agent_version, first_reported_us, reported_us, report_interval_seconds
FROM ingest_agent_sources FINAL
ORDER BY cluster_id, agent_id, node_name, source;

-- name: FindEnabledAgentCluster :one
SELECT cluster_id FROM ingest_agents FINAL
WHERE agent_id = sqlc.arg(agent_id) AND is_enabled AND cluster_id IN (
    SELECT id FROM kubernetes_clusters FINAL WHERE is_enabled AND NOT is_deleted
);

-- name: ListEnabledAgents :many
SELECT agent_id FROM ingest_agents FINAL WHERE is_enabled;
