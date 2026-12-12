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

func Open(dsn secret.Secret) (*ClickHouse, error) {
	conn, err := openConnection(dsn)
	if err != nil {
		return nil, err
	}
	return &ClickHouse{conn: conn, queries: queries.New(conn)}, nil
}

func openConnection(dsn secret.Secret) (*sql.DB, error) {
	if dsn.IsEmpty() {
		return nil, errors.New("CARGOWATCH_CLICKHOUSE_DSN is required")
	}
	options, err := clickhouse.ParseDSN(dsn.Reveal())
	if err != nil {
		return nil, errors.New("invalid CARGOWATCH_CLICKHOUSE_DSN")
	}

	options.Logger = slog.New(slog.DiscardHandler)
	return clickhouse.OpenDB(options), nil
}

func (db *ClickHouse) Close() error {
	return db.conn.Close()
}

func (db *ClickHouse) Check(ctx context.Context) error {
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
	_, err := db.queries.CheckNetworkFlows(ctx)
	return err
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
