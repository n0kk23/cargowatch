-- +goose Up
CREATE TABLE ingest_source_progress (
    cluster_id uuid NOT NULL REFERENCES kubernetes_clusters(id) ON DELETE CASCADE,
    source text NOT NULL,
    last_processed_batch_at timestamptz NOT NULL,
    PRIMARY KEY (cluster_id, source)
);

-- +goose Down
DROP TABLE ingest_source_progress;
