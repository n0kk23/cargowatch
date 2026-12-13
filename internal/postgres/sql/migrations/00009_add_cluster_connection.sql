-- +goose Up
ALTER TABLE kubernetes_clusters
    ADD COLUMN name text NOT NULL DEFAULT '',
    ADD COLUMN first_ready_at timestamptz;

-- A DaemonSet can share one certificate across nodes and source containers.
CREATE TABLE ingest_agent_sources (
    agent_id uuid NOT NULL REFERENCES ingest_agents (id) ON DELETE CASCADE,
    node_name text NOT NULL,
    source text NOT NULL,
    agent_version text NOT NULL,
    reported_at timestamptz NOT NULL,
    PRIMARY KEY (agent_id, node_name, source)
);

-- +goose Down
DROP TABLE ingest_agent_sources;

ALTER TABLE kubernetes_clusters
    DROP COLUMN first_ready_at,
    DROP COLUMN name;
