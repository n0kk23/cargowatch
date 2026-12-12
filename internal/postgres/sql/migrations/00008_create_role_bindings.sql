-- +goose Up
CREATE TABLE role_bindings (
    issuer text NOT NULL,
    group_name text NOT NULL CHECK (btrim(group_name) <> ''),
    role text NOT NULL,
    cluster_id uuid REFERENCES kubernetes_clusters (id) ON DELETE CASCADE,
    CHECK (
        (role = 'admin' AND cluster_id IS NULL)
        OR (role IN ('reader', 'operator') AND cluster_id IS NOT NULL)
    ),
    UNIQUE NULLS NOT DISTINCT (issuer, group_name, role, cluster_id)
);

-- +goose Down
DROP TABLE role_bindings;
