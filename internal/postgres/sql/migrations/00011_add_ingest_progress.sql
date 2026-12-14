-- +goose Up
ALTER TABLE ingest_agent_sources
    ADD COLUMN report_interval_seconds integer CHECK (report_interval_seconds > 0);

ALTER TABLE kubernetes_clusters
    ADD COLUMN last_processed_batch_at timestamptz;

-- +goose Down
ALTER TABLE kubernetes_clusters
    DROP COLUMN last_processed_batch_at;

ALTER TABLE ingest_agent_sources
    DROP COLUMN report_interval_seconds;
