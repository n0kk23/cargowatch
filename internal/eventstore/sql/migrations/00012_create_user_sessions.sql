-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS user_sessions
(
    token_hash String,
    user_id String,
    issuer String,
    email String,
    email_verified Bool,
    name String,
    groups Array(String),
    expires_us Int64,
    revoked Bool
)
ENGINE = ReplacingMergeTree
ORDER BY token_hash
-- Round expiry up for TTL so cleanup never removes a live row.
TTL toDateTime(fromUnixTimestamp64Micro(expires_us) + INTERVAL 1 SECOND);
