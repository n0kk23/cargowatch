-- +goose Up
CREATE TABLE alert_statuses (
    cluster_id uuid NOT NULL REFERENCES kubernetes_clusters (id) ON DELETE CASCADE,
    alert_digest text NOT NULL CHECK (length(alert_digest) = 64),
    acknowledged_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    acknowledged_by uuid,
    resolved_at timestamptz,
    resolved_by uuid,
    PRIMARY KEY (cluster_id, alert_digest),
    CHECK (resolved_at IS NOT NULL OR resolved_by IS NULL)
);

-- +goose Down
DROP TABLE alert_statuses;
