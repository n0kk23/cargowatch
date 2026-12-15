package eventstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"

	"github.com/ClickHouse/clickhouse-go/v2"
	"golang.org/x/sync/semaphore"

	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/secret"
)

//go:generate go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.2-0.20261009151430-8a2671373bf8 generate -f ../../sqlc.yaml

type ClickHouse struct {
	conn    *sql.DB
	queries *queries.Queries

	// One backend owns the registry. Serialize conditional writes that depend on
	// state from a preceding read, since MergeTree provides no row-level CAS.
	registryWrites *semaphore.Weighted
	kafkaInFlight  sync.Map
	stateVersions  *semaphore.Weighted
	stateVersion   uint64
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
	options.Settings["optimize_move_to_prewhere_if_final"] = 0

	options.Logger = slog.New(slog.DiscardHandler)
	return Config{options: options}, nil
}

func Open(config Config) *ClickHouse {
	conn := clickhouse.OpenDB(config.options)
	return &ClickHouse{
		conn:           conn,
		queries:        queries.New(conn),
		registryWrites: semaphore.NewWeighted(1),
		stateVersions:  semaphore.NewWeighted(1),
	}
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
	if _, err := db.queries.CheckNetworkFlows(ctx); err != nil {
		return err
	}
	if _, err := db.queries.CheckPodSecurityEvents(ctx); err != nil {
		return err
	}
	_, err := db.queries.CheckDetectionAlerts(ctx)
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
