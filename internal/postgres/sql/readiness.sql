-- name: CheckRegistry :exec
SELECT cluster.id, cluster.name, cluster.is_enabled, cluster.version, cluster.created_at,
       cluster.updated_at, cluster.first_ready_at, cluster.last_processed_batch_at,
       agent.id, agent.cluster_id, agent.is_enabled,
       report.node_name, report.source, report.agent_version, report.reported_at, report.report_interval_seconds,
       alert.alert_digest, alert.acknowledged_at, alert.acknowledged_by, alert.resolved_at, alert.resolved_by,
       progress.source, progress.last_processed_batch_at,
       receipt.batch_id, receipt.processed, receipt.expires_at, receipt.owner_id
FROM kubernetes_clusters AS cluster
CROSS JOIN ingest_agents AS agent
LEFT JOIN ingest_agent_sources AS report ON report.agent_id = agent.id
LEFT JOIN alert_statuses AS alert ON alert.cluster_id = cluster.id
LEFT JOIN ingest_source_progress AS progress ON progress.cluster_id = cluster.id
LEFT JOIN kafka_batch_receipts AS receipt ON receipt.cluster_id = cluster.id
LIMIT 0;
