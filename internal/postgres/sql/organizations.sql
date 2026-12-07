-- name: CreateOrganization :one
INSERT INTO organizations DEFAULT VALUES
RETURNING id, version, created_at, updated_at;
