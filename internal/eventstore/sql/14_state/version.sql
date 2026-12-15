-- name: LatestStateVersion :one
SELECT CAST(greatest(
    (SELECT max(version) FROM ingest_agents),
    (SELECT max(version) FROM ingest_agent_sources),
    (SELECT max(version) FROM role_bindings),
    (SELECT max(version) FROM role_permissions),
    (SELECT max(version) FROM alert_statuses),
    (SELECT max(version) FROM cargowatch_detection_alerts)
) AS UInt64) AS version;
