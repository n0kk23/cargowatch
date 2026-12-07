-- +goose Up
CREATE TABLE ingest_agents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    cluster_id uuid NOT NULL REFERENCES kubernetes_clusters (id) ON DELETE CASCADE,
    is_enabled boolean NOT NULL DEFAULT true
);

CREATE INDEX ingest_agents_cluster_id_idx ON ingest_agents (cluster_id);

-- +goose Down
DROP TABLE ingest_agents;
