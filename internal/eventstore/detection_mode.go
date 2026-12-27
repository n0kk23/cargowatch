package eventstore

import (
	"context"
	"database/sql"
	"errors"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) InitializeDetectionMode(ctx context.Context, enabled bool) error {
	_, err := db.DetectionEnabled(ctx)
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	// The strict insert lets a single replica initialize the installation.
	// An existing value wins over a replica's local startup default.
	err = db.queries.WriteDetectionMode(ctx, queries.WriteDetectionModeParams{Enabled: enabled})
	if keeperConflict(err) {
		_, err = db.DetectionEnabled(ctx)
	}
	return err
}

func (db *ClickHouse) DetectionEnabled(ctx context.Context) (bool, error) {
	return db.queries.DetectionEnabled(ctx)
}

func (db *ClickHouse) SetDetectionMode(ctx context.Context, enabled bool) error {
	// A PUT replaces the single value atomically. Keeper orders concurrent
	// writes, so the last committed value takes effect.
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"keeper_map_strict_mode": 0}))
	return db.queries.WriteDetectionMode(ctx, queries.WriteDetectionModeParams{Enabled: enabled})
}
