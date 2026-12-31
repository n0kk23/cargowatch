-- +goose NO TRANSACTION
-- +goose Up
-- Keep the existing Ready aggregate so older reports and first contact times survive.
-- The snapshot's timestamp ties it to the latest Ready even during mixed-version writes.
ALTER TABLE ingest_agent_sources ADD COLUMN IF NOT EXISTS diagnostics
    SimpleAggregateFunction(max, Tuple(Int64, Bool, Int64, Int64, Nullable(Int64), Nullable(Int64)));
