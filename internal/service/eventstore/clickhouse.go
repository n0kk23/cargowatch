package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/audit"
	"cargowatch/internal/service/auditsvc"
	"cargowatch/internal/service/eventstore/queries"
)

//go:generate go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.2-0.20261009151430-8a2671373bf8 generate -f ../../../sqlc.yaml

//go:embed schema.sql
var schema string

//go:embed insert.sql
var insertBatch string

type ClickHouse struct {
	conn    *sql.DB
	queries *queries.Queries
}

func Open(dsn string) (*ClickHouse, error) {
	if dsn == "" {
		return nil, errors.New("CARGOWATCH_CLICKHOUSE_DSN is required")
	}
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, errors.New("invalid CARGOWATCH_CLICKHOUSE_DSN")
	}

	conn := clickhouse.OpenDB(options)
	return &ClickHouse{conn: conn, queries: queries.New(conn)}, nil
}

func (db *ClickHouse) Close() error {
	return db.conn.Close()
}

func (db *ClickHouse) Migrate(ctx context.Context) error {
	for _, migration := range []string{schema, runtimeSchema} {
		if _, err := db.conn.ExecContext(ctx, migration); err != nil {
			return err
		}
	}
	return nil
}

func (db *ClickHouse) Check(ctx context.Context) error {
	if _, err := db.queries.CheckEvents(ctx); err != nil {
		return err
	}
	_, err := db.queries.CheckRuntimeEvents(ctx)
	return err
}

func (db *ClickHouse) Insert(ctx context.Context, records []audit.AccessEvent) error {
	if len(records) == 0 {
		return nil
	}

	return db.writeBatch(ctx, insertBatch, func(statement *sql.Stmt) error {
		for _, record := range records {
			payload, err := json.Marshal(record)
			if err != nil {
				return err
			}
			namespace := ""
			if record.Target != nil {
				namespace = record.Target.Namespace
			}

			key := auditsvc.KeyOf(record)
			if _, err := statement.ExecContext(ctx, key.RequestedUS, key.ClusterID, key.AuditID, key.Stage,
				record.Actor.Username, namespace, record.Outcome, record.Verb, string(payload)); err != nil {
				return err
			}
		}
		return nil
	})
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

func (db *ClickHouse) List(ctx context.Context, query auditsvc.Query) ([]audit.AccessEvent, error) {
	if query.Limit < 1 || query.Limit > 501 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	params := queries.ListEventsParams{
		FilterCluster:   query.ClusterID,
		FilterActor:     query.Actor,
		FilterNamespace: query.Namespace,
		FilterOutcome:   query.Outcome,
		FilterVerb:      query.Verb,
		PageLimit:       uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs = key.RequestedUS
		params.CursorCluster = key.ClusterID
		params.CursorAuditID = key.AuditID
		params.CursorStage = key.Stage
	}

	payloads, err := db.queries.ListEvents(ctx, params)
	if err != nil {
		return nil, err
	}

	records := make([]audit.AccessEvent, 0, len(payloads))
	for _, payload := range payloads {
		var record audit.AccessEvent
		if err := json.Unmarshal([]byte(payload), &record); err != nil {
			return nil, errors.New("invalid stored audit event")
		}
		records = append(records, record)
	}
	return records, nil
}
