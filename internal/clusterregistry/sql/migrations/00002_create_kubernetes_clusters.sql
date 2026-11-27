-- +goose Up
CREATE TABLE kubernetes_clusters (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id uuid NOT NULL,
    kubeconfig_path text NOT NULL DEFAULT '' CHECK (kubeconfig_path = '' OR left(kubeconfig_path, 1) = '/'),
    is_enabled boolean NOT NULL DEFAULT true,
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT kubernetes_clusters_organization_id_fkey
        FOREIGN KEY (organization_id) REFERENCES organizations (id)
);

CREATE INDEX kubernetes_clusters_organization_id_idx ON kubernetes_clusters (organization_id);

-- +goose Down
DROP TABLE kubernetes_clusters;
