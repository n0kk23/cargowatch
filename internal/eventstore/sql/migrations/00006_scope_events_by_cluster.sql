-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_cluster_audit_events
(
    requested_us Int64,
    cluster_id LowCardinality(String),
    audit_id String,
    stage LowCardinality(String),
    actor String,
    namespace LowCardinality(String),
    outcome LowCardinality(String),
    verb LowCardinality(String),
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(requested_us, 'UTC'))
ORDER BY (requested_us, cluster_id, audit_id, stage);

CREATE TABLE IF NOT EXISTS cargowatch_cluster_runtime_events
(
    occurred_us Int64,
    cluster_id LowCardinality(String),
    node LowCardinality(String),
    exec_id String,
    event_type LowCardinality(String),
    namespace LowCardinality(String),
    pod String,
    container LowCardinality(String),
    payload String CODEC(ZSTD)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(occurred_us, 'UTC'))
ORDER BY (occurred_us, cluster_id, node, exec_id, event_type);

CREATE TABLE IF NOT EXISTS cargowatch_cluster_image_observations
(
    occurred_us Int64,
    cluster_id LowCardinality(String),
    node LowCardinality(String),
    source LowCardinality(String),
    event_id String,
    pod_uid String,
    image_id String,
    event_kind LowCardinality(String),
    payload String CODEC(ZSTD),
    event_source LowCardinality(String) MATERIALIZED if(source = 'pod_last_termination', 'pod_status', source),
    event_node LowCardinality(String) MATERIALIZED if(source = 'kubelet', '', node),
    last_observed_ns Int64 MATERIALIZED ifNull(
        toUnixTimestamp64Nano(parseDateTime64BestEffortOrNull(JSONExtractString(payload, 'lastObservedAt'), 9, 'UTC')),
        0
    ),
    -- Rank kubelet snapshots by count, time and available metadata, in that order.
    -- Prefer the snapshot with image metadata for a start observed through both Pod sources.
    observation_version UInt128 MATERIALIZED multiIf(
        source = 'kubelet',
        bitShiftLeft(toUInt128(JSONExtractUInt(payload, 'observationCount')), 65)
            + bitShiftLeft(toUInt128(greatest(last_observed_ns, 0)), 2)
            + 2 * toUInt128(node != '') + toUInt128(JSONExtractString(payload, 'requestedImage') != ''),
        source = 'pod_status', toUInt128(1),
        toUInt128(0)
    )
)
ENGINE = ReplacingMergeTree(observation_version)
PARTITION BY toYYYYMM(fromUnixTimestamp64Micro(occurred_us, 'UTC'))
ORDER BY (occurred_us, cluster_id, event_source, event_node, event_id);

INSERT INTO cargowatch_cluster_audit_events
    (requested_us, cluster_id, audit_id, stage, actor, namespace, outcome, verb, payload)
SELECT requested_us, cluster_id, audit_id, stage, actor, namespace, outcome, verb, payload
FROM cargowatch_audit_events FINAL;

INSERT INTO cargowatch_cluster_runtime_events
    (occurred_us, cluster_id, node, exec_id, event_type, namespace, pod, container, payload)
SELECT occurred_us, cluster_id, node, exec_id, event_type, namespace, pod, container, payload
FROM cargowatch_runtime_events FINAL;

INSERT INTO cargowatch_cluster_image_observations
    (occurred_us, cluster_id, node, source, event_id, pod_uid, image_id, event_kind, payload)
SELECT occurred_us, cluster_id, node, source, event_id, pod_uid, image_id, event_kind, payload
FROM cargowatch_image_observations FINAL;
