-- +goose Up
-- Existing sessions start without grants. A new OIDC login loads group membership.
ALTER TABLE user_sessions ADD COLUMN groups jsonb NOT NULL DEFAULT '[]'::jsonb;

-- +goose Down
ALTER TABLE user_sessions DROP COLUMN groups;
