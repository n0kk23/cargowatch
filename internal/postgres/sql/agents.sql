-- name: FindEnabledAgentCluster :one
SELECT cluster.id AS cluster_id
FROM ingest_agents AS agent
JOIN kubernetes_clusters AS cluster ON cluster.id = agent.cluster_id
WHERE agent.id = $1 AND agent.is_enabled AND cluster.is_enabled;

-- name: RecordAgentReady :execrows
-- Keep the first connection and its report in the same statement. The cluster
-- row update also serializes this check with a concurrent disable.
WITH enabled_agent AS (
    SELECT agent.id, agent.cluster_id
    FROM ingest_agents AS agent
    WHERE agent.id = sqlc.arg(agent_id) AND agent.is_enabled
    FOR SHARE
), connected_cluster AS (
    UPDATE kubernetes_clusters AS cluster
    SET first_ready_at = COALESCE(cluster.first_ready_at, clock_timestamp())
    FROM enabled_agent
    WHERE cluster.id = enabled_agent.cluster_id AND cluster.is_enabled
    RETURNING enabled_agent.id AS agent_id
)
INSERT INTO ingest_agent_sources (agent_id, node_name, source, agent_version, reported_at, report_interval_seconds)
SELECT connected_cluster.agent_id, sqlc.arg(node_name), sqlc.arg(source), sqlc.arg(agent_version),
       clock_timestamp(), sqlc.narg(report_interval_seconds)
FROM connected_cluster
ON CONFLICT (agent_id, node_name, source) DO UPDATE
SET agent_version = EXCLUDED.agent_version,
    reported_at = EXCLUDED.reported_at,
    report_interval_seconds = EXCLUDED.report_interval_seconds;

-- name: RegisterAgent :execrows
-- A retry succeeds only for the original cluster and preserves is_enabled.
INSERT INTO ingest_agents (id, cluster_id)
VALUES (sqlc.arg(agent_id), sqlc.arg(cluster_id))
ON CONFLICT (id) DO UPDATE SET cluster_id = ingest_agents.cluster_id
WHERE ingest_agents.cluster_id = EXCLUDED.cluster_id;
