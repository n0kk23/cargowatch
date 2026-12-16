-- name: FindAccessEvent :one
SELECT payload
FROM cargowatch_cluster_audit_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND audit_id = {arg_audit_id:String}
  AND ({arg_namespace:String} = '' OR namespace = {arg_namespace:String})
ORDER BY requested_us DESC, multiIf(stage = 'Panic', 0, stage = 'ResponseComplete', 1, stage = 'ResponseStarted', 2, 3)
LIMIT 1;

-- name: FindExecProcesses :many
SELECT payload
FROM cargowatch_cluster_runtime_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND namespace = {arg_namespace:String}
  AND pod = {arg_pod:String}
  AND ({arg_pod_uid:String} = '' OR pod_uid = {arg_pod_uid:String})
  AND ({arg_container:String} = '' OR container = {arg_container:String})
  AND event_type = 'process_exec'
  AND occurred_us >= {arg_from:Int64}
  AND occurred_us <= {arg_through:Int64}
ORDER BY occurred_us ASC, node ASC, exec_id ASC
LIMIT {arg_limit:UInt64};

-- name: FindProcessExits :many
SELECT payload
FROM cargowatch_cluster_runtime_events FINAL
WHERE cluster_id = {arg_cluster:String}
  AND event_type = 'process_exit'
  AND namespace = {arg_namespace:String}
  AND occurred_us >= {arg_from:Int64}
  AND exec_id IN {arg_ids:Array(String)}
  AND arrayExists((candidate_node, candidate_id, candidate_start) ->
      node = candidate_node AND exec_id = candidate_id AND occurred_us >= candidate_start,
      {arg_nodes:Array(String)}, {arg_ids:Array(String)}, {arg_starts:Array(Int64)})
ORDER BY occurred_us ASC, node ASC, exec_id ASC
LIMIT 1 BY node, exec_id;

-- name: CountCompetingExec :one
SELECT count() AS match_count
FROM (
    SELECT audit_id
    FROM (
        SELECT audit_id, namespace, outcome, verb, stage, requested_us, payload,
               toUnixTimestamp64Micro(parseDateTime64BestEffortOrNull(JSONExtractString(payload, 'observedAt'), 6, 'UTC')) AS observed_us
        FROM cargowatch_cluster_audit_events FINAL
        WHERE cluster_id = {arg_cluster:String}
          AND audit_id != {arg_audit_id:String}
          AND requested_us >= {arg_from:Int64}
          AND requested_us <= {arg_through:Int64}
        ORDER BY requested_us DESC, multiIf(stage = 'Panic', 0, stage = 'ResponseComplete', 1, stage = 'ResponseStarted', 2, 3)
        LIMIT 1 BY audit_id
    )
    WHERE namespace = {arg_namespace:String}
      AND outcome = 'accepted'
      AND verb IN ('get', 'create')
      AND JSONExtractString(payload, 'target', 'apiGroup') = ''
      AND JSONExtractString(payload, 'target', 'resource') = 'pods'
      AND JSONExtractString(payload, 'target', 'subresource') = 'exec'
      AND JSONExtractString(payload, 'target', 'name') = {arg_pod:String}
      AND ({arg_pod_uid:String} = '' OR JSONExtractString(payload, 'target', 'uid') = ''
           OR JSONExtractString(payload, 'target', 'uid') = {arg_pod_uid:String})
      AND ({arg_container:String} = '' OR JSONExtractString(payload, 'execContainer') = ''
           OR JSONExtractString(payload, 'execContainer') = {arg_container:String})
      AND (stage != 'ResponseComplete' OR observed_us IS NULL OR observed_us < requested_us
           OR observed_us >= {arg_completed_after:Int64})
    LIMIT 1
);

-- name: FindSequenceAudits :many
SELECT payload
FROM cargowatch_cluster_audit_events FINAL
CROSS JOIN (
    SELECT {arg_has_cursor:Bool} AS param_has_cursor,
           {arg_after_id:String} AS param_after_id,
           {arg_namespaces:Array(String)} AS param_namespaces,
           {arg_pods:Array(String)} AS param_pods
) AS parameters
WHERE cluster_id = {arg_cluster:String}
  AND requested_us >= greatest(arrayMin({arg_starts:Array(Int64)}), {arg_after_us:Int64})
  AND requested_us <= arrayMax({arg_ends:Array(Int64)})
  AND (NOT param_has_cursor OR (requested_us, audit_id) > ({arg_after_us:Int64}, param_after_id))
  AND stage = 'ResponseComplete'
  AND outcome = 'accepted'
  AND verb IN ('get', 'create')
  AND exec_pod != ''
  AND arrayExists(i -> namespace = param_namespaces[i]
       AND exec_pod = param_pods[i]
       AND requested_us BETWEEN {arg_starts:Array(Int64)}[i] AND {arg_ends:Array(Int64)}[i],
       arrayEnumerate({arg_starts:Array(Int64)}))
ORDER BY requested_us ASC, audit_id ASC
LIMIT {arg_limit:UInt64};

-- name: FindSequenceProcesses :many
SELECT CAST(search_index AS UInt32) AS window_index, occurred_us, node, exec_id, pod_uid, container
FROM (
    SELECT arrayJoin(arrayFilter(i -> namespace = param_namespaces[i]
               AND pod = param_pods[i]
               AND occurred_us BETWEEN {arg_starts:Array(Int64)}[i] AND {arg_ends:Array(Int64)}[i]
               AND (param_uids[i] = '' OR pod_uid = '' OR pod_uid = param_uids[i])
               AND (param_containers[i] = '' OR container = '' OR container = param_containers[i]),
               arrayEnumerate({arg_starts:Array(Int64)}))) AS search_index,
           occurred_us, node, exec_id, pod_uid, container
    FROM cargowatch_cluster_runtime_events FINAL
    CROSS JOIN (
        SELECT {arg_namespaces:Array(String)} AS param_namespaces,
               {arg_pods:Array(String)} AS param_pods,
               {arg_uids:Array(String)} AS param_uids,
               {arg_containers:Array(String)} AS param_containers
    ) AS parameters
    WHERE cluster_id = {arg_cluster:String}
      AND occurred_us >= arrayMin({arg_starts:Array(Int64)})
      AND occurred_us <= arrayMax({arg_ends:Array(Int64)})
      AND event_type = 'process_exec'
      AND {arg_limit:UInt64} > 0
)
ORDER BY search_index ASC, occurred_us ASC, node ASC, exec_id ASC
LIMIT {arg_limit:UInt64} BY search_index;

-- name: FindCompetingSequenceExecs :many
SELECT DISTINCT CAST(search_index AS UInt32) AS window_index
FROM (
    SELECT arrayJoin(arrayFilter(i -> audit_id != param_audit_ids[i]
               AND namespace = param_namespaces[i]
               AND exec_pod = param_pods[i]
               AND requested_us BETWEEN {arg_starts:Array(Int64)}[i] AND {arg_ends:Array(Int64)}[i]
               AND (param_uids[i] = '' OR exec_pod_uid = '' OR exec_pod_uid = param_uids[i])
               AND (param_containers[i] = '' OR exec_container = '' OR exec_container = param_containers[i])
               AND (exec_observed_us IS NULL OR exec_observed_us < requested_us OR exec_observed_us >= param_completed_after[i]),
               arrayEnumerate({arg_starts:Array(Int64)}))) AS search_index
    FROM cargowatch_cluster_audit_events FINAL
    CROSS JOIN (
        SELECT {arg_audit_ids:Array(String)} AS param_audit_ids,
               {arg_namespaces:Array(String)} AS param_namespaces,
               {arg_pods:Array(String)} AS param_pods,
               {arg_uids:Array(String)} AS param_uids,
               {arg_containers:Array(String)} AS param_containers,
               {arg_completed_after:Array(Int64)} AS param_completed_after
    ) AS parameters
    WHERE cluster_id = {arg_cluster:String}
      AND requested_us >= arrayMin({arg_starts:Array(Int64)})
      AND requested_us <= arrayMax({arg_ends:Array(Int64)})
      AND stage = 'ResponseComplete'
      AND outcome = 'accepted'
      AND verb IN ('get', 'create')
      AND exec_pod != ''
);
