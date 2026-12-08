-- +goose Up
CREATE TABLE user_sessions (
    token_hash bytea PRIMARY KEY CHECK (octet_length(token_hash) = 32),
    user_id uuid NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL
);

CREATE INDEX user_sessions_user_expiry ON user_sessions (user_id, expires_at);

-- +goose Down
DROP TABLE user_sessions;
