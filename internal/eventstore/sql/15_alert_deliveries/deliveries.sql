-- name: ListUndeliveredAlerts :many
SELECT DISTINCT
    CAST(lower(hex(SHA256(toJSONString(tuple(a.cluster_id, toString(a.event_time_us), a.source, a.rule_id, a.event_key, r.channel))))) AS String) AS alert_id,
    a.cluster_id, a.event_time_us, a.source, a.rule_id, a.namespace, r.channel
FROM cargowatch_detection_alerts AS a FINAL
INNER JOIN (
    SELECT cluster_id, namespace, rule_id, channel, from_us, version
    FROM cargowatch_alert_routes FINAL
    WHERE NOT deleted
      AND has(splitByChar(',', {channels:String}), channel)
      AND cluster_id IN (SELECT id FROM kubernetes_clusters WHERE NOT is_deleted)
) AS r ON a.cluster_id = r.cluster_id AND a.rule_id = r.rule_id
WHERE (r.namespace = '' OR a.namespace = r.namespace)
  AND a.event_time_us >= r.from_us
  AND a.version > r.version
  AND alert_id NOT IN (SELECT alert_id FROM cargowatch_alert_deliveries)
ORDER BY a.event_time_us, alert_id
LIMIT {batch_size:UInt64};
