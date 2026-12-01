-- +goose Up
CREATE TABLE kubernetes_clusters (
    id uuid PRIMARY KEY,
    organization_id uuid NOT NULL,
    kubeconfig_path text NOT NULL DEFAULT '' CHECK (kubeconfig_path = '' OR left(kubeconfig_path, 1) = '/'),
    enabled boolean NOT NULL DEFAULT true
);

-- +goose Down
DROP TABLE kubernetes_clusters;
