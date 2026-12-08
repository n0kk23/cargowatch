-- name: StartUserSession :exec
WITH current_user_row AS (
    INSERT INTO users (issuer, subject, email, email_verified, name)
    VALUES (sqlc.arg(issuer), sqlc.arg(subject), sqlc.arg(email), sqlc.arg(email_verified), sqlc.arg(name))
    ON CONFLICT (issuer, subject) DO UPDATE SET
        email = EXCLUDED.email,
        email_verified = EXCLUDED.email_verified,
        name = EXCLUDED.name
    RETURNING id
), expired_sessions AS (
    DELETE FROM user_sessions
    WHERE user_id = (SELECT id FROM current_user_row) AND expires_at <= CURRENT_TIMESTAMP
)
INSERT INTO user_sessions (token_hash, user_id, expires_at)
SELECT sqlc.arg(token_hash), id, CURRENT_TIMESTAMP + sqlc.arg(lifetime_seconds)::bigint * INTERVAL '1 second'
FROM current_user_row;

-- name: FindSessionProfile :one
SELECT users.id, users.email, users.email_verified, users.name
FROM users JOIN user_sessions ON user_sessions.user_id = users.id
WHERE user_sessions.token_hash = $1 AND user_sessions.expires_at > CURRENT_TIMESTAMP;

-- name: EndUserSession :exec
DELETE FROM user_sessions WHERE token_hash = $1;

-- name: CheckAccounts :exec
SELECT users.id, users.issuer, users.subject, users.email, users.email_verified, users.name,
       user_sessions.token_hash, user_sessions.user_id, user_sessions.expires_at
FROM users CROSS JOIN user_sessions
LIMIT 0;
