-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS cargowatch_image_observations
(
    organization_id LowCardinality(String),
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
ORDER BY (organization_id, occurred_us, cluster_id, event_source, event_node, event_id);

INSERT INTO cargowatch_image_observations
    (organization_id, occurred_us, cluster_id, node, source, event_id, pod_uid, image_id, event_kind, payload)
SELECT organization_id, occurred_us, cluster_id, node, source, event_id, pod_uid, image_id, event_kind, payload
FROM cargowatch_image_events;
