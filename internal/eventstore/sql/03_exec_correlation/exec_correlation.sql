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
  AND ({arg_pod_uid:String} = '' OR JSONExtractString(payload, 'podUid') = {arg_pod_uid:String}
       OR ({arg_sequence:Bool} AND JSONExtractString(payload, 'podUid') = ''))
  AND ({arg_container:String} = '' OR container = {arg_container:String} OR ({arg_sequence:Bool} AND container = ''))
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
          AND (NOT {arg_sequence:Bool} OR stage = 'ResponseComplete')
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
WHERE cluster_id = {arg_cluster:String}
  AND requested_us >= {arg_from:Int64}
  AND requested_us <= {arg_through:Int64}
  AND namespace = {arg_namespace:String}
  AND stage = 'ResponseComplete'
  AND outcome = 'accepted'
  AND verb IN ('get', 'create')
  AND JSONExtractString(payload, 'target', 'apiGroup') = ''
  AND JSONExtractString(payload, 'target', 'resource') = 'pods'
  AND JSONExtractString(payload, 'target', 'subresource') = 'exec'
  AND JSONExtractString(payload, 'target', 'name') = {arg_pod:String}
ORDER BY requested_us ASC, audit_id ASC;
