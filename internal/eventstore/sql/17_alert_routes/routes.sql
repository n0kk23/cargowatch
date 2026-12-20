-- name: ListAlertRoutes :many
SELECT route_id, rule_id, channel, from_us
FROM cargowatch_alert_routes FINAL
WHERE cluster_id = {cluster_id:String} AND namespace = {namespace:String}
GROUP BY route_id, rule_id, channel, from_us
HAVING NOT argMax(deleted, version)
ORDER BY rule_id, channel, route_id;

-- name: AlertRouteClock :one
SELECT CAST(toUnixTimestamp64Micro(now64(6)) AS Int64) AS from_us;

-- name: WriteAlertRoute :exec
INSERT INTO cargowatch_alert_routes (cluster_id, namespace, route_id, rule_id, channel, from_us, deleted, actor_id, version)
SELECT {cluster_id:String}, {namespace:String}, {route_id:String}, {rule_id:String},
       {channel:String}, {from_us:Int64}, false, {actor_id:String}, {version:UInt64};

-- name: DeleteAlertRoute :exec
INSERT INTO cargowatch_alert_routes (cluster_id, namespace, route_id, rule_id, channel, from_us, deleted, actor_id, version)
SELECT cluster_id, namespace, route_id, rule_id, channel, from_us, true, {actor_id:String}, {version:UInt64}
FROM cargowatch_alert_routes FINAL
WHERE cluster_id = {cluster_id:String} AND namespace = {namespace:String} AND route_id = {route_id:String}
GROUP BY cluster_id, namespace, route_id, rule_id, channel, from_us
HAVING NOT argMax(deleted, version);

-- name: CheckAlertRoutes :exec
SELECT cluster_id, namespace, route_id, rule_id, channel, from_us, deleted, actor_id, changed_us, version FROM cargowatch_alert_routes LIMIT 0;
