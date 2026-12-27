package eventstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/secret"
)

//go:generate go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.2-0.20261009151430-8a2671373bf8 generate -f ../../sqlc.yaml

type ClickHouse struct {
	conn    *sql.DB
	queries *queries.Queries
}

// Config holds driver options prepared by ParseDSN. The options can contain credentials.
type Config struct {
	options *clickhouse.Options
}

func ParseDSN(dsn secret.Secret) (Config, error) {
	if dsn.IsEmpty() {
		return Config{}, errors.New("ClickHouse DSN is required")
	}
	options, err := clickhouse.ParseDSN(dsn.Reveal())
	if err != nil {
		return Config{}, errors.New("invalid ClickHouse DSN")
	}

	if options.Settings == nil {
		options.Settings = make(clickhouse.Settings)
	}
	// Registry writes must be visible when the statement returns.
	options.Settings["async_insert"] = 0
	options.Settings["keeper_map_strict_mode"] = 1
	options.Settings["optimize_move_to_prewhere_if_final"] = 0

	options.Logger = slog.New(slog.DiscardHandler)
	return Config{options: options}, nil
}

func Open(config Config) *ClickHouse {
	conn := clickhouse.OpenDB(config.options)
	return &ClickHouse{
		conn: conn, queries: queries.New(conn),
	}
}

func (db *ClickHouse) Close() error {
	return db.conn.Close()
}

func (db *ClickHouse) Check(ctx context.Context) error {
	if err := db.CheckEvents(ctx); err != nil {
		return err
	}
	if err := db.queries.CheckDetectionSettings(ctx); err != nil {
		return err
	}
	if err := db.queries.CheckCustomDetectionRules(ctx); err != nil {
		return err
	}
	return db.queries.CheckAlertRoutes(ctx)
}

func (db *ClickHouse) CheckEvents(ctx context.Context) error {
	if _, err := db.queries.CheckEvents(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckRuntimeEvents(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckImageEvents(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckDeploymentChanges(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckNetworkFlows(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckPodSecurityEvents(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckDetectionAlerts(ctx); err != nil {
		return err
	}
	if err := db.queries.CheckIncidents(ctx); err != nil {
		return err
	}
	return db.queries.CheckIncidentChanges(ctx)
}

func (db *ClickHouse) writeBatch(ctx context.Context, statementSQL string, appendRecords func(*sql.Stmt) error) error {
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"async_insert": 0}))
	batch, err := db.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = batch.Rollback() }()

	statement, err := batch.PrepareContext(ctx, statementSQL)
	if err != nil {
		return err
	}
	defer func() { _ = statement.Close() }()

	if err := appendRecords(statement); err != nil {
		return err
	}
	return batch.Commit()
}
