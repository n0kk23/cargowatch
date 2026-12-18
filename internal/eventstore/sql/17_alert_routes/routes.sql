-- name: ListAlertRoutes :many
SELECT route_id, rule_id, channel, from_us
FROM cargowatch_alert_routes FINAL
WHERE cluster_id = {cluster_id:String} AND namespace = {namespace:String} AND NOT deleted
ORDER BY rule_id, channel, route_id;

-- name: AlertRouteClock :one
SELECT CAST(toUnixTimestamp64Micro(now64(6)) AS Int64) AS from_us;

-- name: WriteAlertRoute :exec
INSERT INTO cargowatch_alert_routes (cluster_id, namespace, route_id, rule_id, channel, from_us, deleted, version)
SELECT {cluster_id:String}, {namespace:String}, {route_id:String}, {rule_id:String},
       {channel:String}, {from_us:Int64}, {deleted:Bool}, {version:UInt64};

-- name: CheckAlertRoutes :exec
SELECT cluster_id, namespace, route_id, rule_id, channel, from_us, deleted, version FROM cargowatch_alert_routes LIMIT 0;
