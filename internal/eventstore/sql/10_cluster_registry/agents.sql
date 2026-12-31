-- name: FindAgentCluster :one
SELECT cluster_id, is_enabled, version FROM ingest_agents WHERE agent_id = sqlc.arg(agent_id);

-- name: WriteAgent :exec
INSERT INTO ingest_agents (agent_id, cluster_id, is_enabled, version) VALUES (?, ?, ?, ?);

-- name: WriteReady :exec
INSERT INTO ingest_agent_sources (cluster_id, agent_id, node_name, source, first_reported_us, report, diagnostics)
SELECT {cluster_id:String}, {agent_id:String}, {node_name:String}, {source:String}, {reported_us:Int64},
       tuple({reported_us:Int64}, {agent_version:String}, {report_interval_seconds:Int32}),
       tuple({reported_us:Int64}, {has_diagnostics:Bool}, {queue_bytes:Int64}, {queue_batches:Int64},
             {unacknowledged_seconds:Nullable(Int64)}, {discarded_records:Nullable(Int64)});

-- name: ListReadyReports :many
SELECT cluster_id, agent_id, node_name, source,
       CAST(tupleElement(report, 2) AS String) AS agent_version,
       CAST(first_reported_us AS Int64) AS first_reported_us,
       CAST(tupleElement(report, 1) AS Int64) AS reported_us,
       CAST(tupleElement(report, 3) AS Int32) AS report_interval_seconds,
       CAST(tupleElement(diagnostics, 1) = tupleElement(report, 1) AND tupleElement(diagnostics, 2) AS Bool) AS has_diagnostics,
       CAST(tupleElement(diagnostics, 3) AS Int64) AS queue_bytes,
       CAST(tupleElement(diagnostics, 4) AS Int64) AS queue_batches,
       CAST(tupleElement(diagnostics, 5) AS Nullable(Int64)) AS unacknowledged_seconds,
       CAST(tupleElement(diagnostics, 6) AS Nullable(Int64)) AS discarded_records
FROM ingest_agent_sources FINAL
ORDER BY cluster_id, agent_id, node_name, source;

-- name: ListEnabledAgents :many
SELECT agent_id, cluster_id FROM ingest_agents WHERE is_enabled;
