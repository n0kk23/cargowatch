-- name: FindAgentCluster :one
SELECT cluster_id, is_enabled, version FROM ingest_agents WHERE agent_id = sqlc.arg(agent_id);

-- name: WriteAgent :exec
INSERT INTO ingest_agents (agent_id, cluster_id, is_enabled, version) VALUES (?, ?, ?, ?);

-- name: WriteReady :exec
INSERT INTO ingest_agent_sources (cluster_id, agent_id, node_name, source, first_reported_us, report)
SELECT {cluster_id:String}, {agent_id:String}, {node_name:String}, {source:String}, {reported_us:Int64},
       tuple({reported_us:Int64}, {agent_version:String}, {report_interval_seconds:Int32});

-- name: ListReadyReports :many
SELECT cluster_id, agent_id, node_name, source,
       CAST(tupleElement(report, 2) AS String) AS agent_version,
       CAST(first_reported_us AS Int64) AS first_reported_us,
       CAST(tupleElement(report, 1) AS Int64) AS reported_us,
       CAST(tupleElement(report, 3) AS Int32) AS report_interval_seconds
FROM ingest_agent_sources FINAL
ORDER BY cluster_id, agent_id, node_name, source;

-- name: ListEnabledAgents :many
SELECT agent_id, cluster_id FROM ingest_agents WHERE is_enabled;
