-- +goose Up
CREATE TABLE organizations (
    id uuid PRIMARY KEY
);

INSERT INTO organizations (id)
SELECT DISTINCT organization_id FROM kubernetes_clusters;

ALTER TABLE kubernetes_clusters
    ADD CONSTRAINT kubernetes_clusters_organization_id_fkey
    FOREIGN KEY (organization_id) REFERENCES organizations (id);

CREATE INDEX kubernetes_clusters_organization_id_idx ON kubernetes_clusters (organization_id);

-- +goose Down
DROP INDEX kubernetes_clusters_organization_id_idx;
ALTER TABLE kubernetes_clusters DROP CONSTRAINT kubernetes_clusters_organization_id_fkey;
DROP TABLE organizations;
