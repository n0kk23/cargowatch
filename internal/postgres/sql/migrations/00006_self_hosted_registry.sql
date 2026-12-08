-- +goose Up
ALTER TABLE kubernetes_clusters
    DROP COLUMN organization_id,
    DROP COLUMN kubeconfig_path;

DROP TABLE organizations;
