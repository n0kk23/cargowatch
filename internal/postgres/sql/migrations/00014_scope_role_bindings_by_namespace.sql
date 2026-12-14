-- +goose Up
ALTER TABLE role_bindings ADD COLUMN namespace text NOT NULL DEFAULT '';
ALTER TABLE role_bindings ADD CONSTRAINT role_bindings_namespace_check
    CHECK (namespace = '' OR (role = 'reader' AND length(namespace) <= 63 AND namespace ~ '^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'));
ALTER TABLE role_bindings DROP CONSTRAINT role_bindings_issuer_group_name_role_cluster_id_key;
ALTER TABLE role_bindings ADD CONSTRAINT role_bindings_scope_key
    UNIQUE NULLS NOT DISTINCT (issuer, group_name, role, cluster_id, namespace);

-- +goose Down
-- Discard namespace grants before removing their scope to avoid promoting them.
DELETE FROM role_bindings WHERE namespace <> '';
ALTER TABLE role_bindings DROP CONSTRAINT role_bindings_scope_key;
ALTER TABLE role_bindings DROP COLUMN namespace;
ALTER TABLE role_bindings ADD CONSTRAINT role_bindings_issuer_group_name_role_cluster_id_key
    UNIQUE NULLS NOT DISTINCT (issuer, group_name, role, cluster_id);
