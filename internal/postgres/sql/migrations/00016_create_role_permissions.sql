-- +goose Up
CREATE TABLE role_permissions (
    role text PRIMARY KEY CHECK (role IN ('admin', 'operator', 'reader')),
    permissions jsonb NOT NULL CHECK (jsonb_typeof(permissions) = 'array')
);

-- +goose Down
DROP TABLE role_permissions;
