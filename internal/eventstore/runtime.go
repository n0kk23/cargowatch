package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"cargowatch/internal/event/process"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/02_runtime_events/insert.sql
var runtimeInsert string

func (db *ClickHouse) InsertRuntime(ctx context.Context, records []process.Event) error {
	if len(records) == 0 {
		return nil
	}

	return db.writeBatch(ctx, runtimeInsert, func(statement *sql.Stmt) error {
		for _, record := range records {
			payload, err := json.Marshal(record)
			if err != nil {
				return err
			}

			key := record.CursorKey()
			if _, err := statement.ExecContext(
				ctx,
				key.OccurredUS,
				key.ClusterID,
				key.Node,
				key.ExecID,
				string(key.Type),
				record.Namespace,
				record.Pod,
				record.Container,
				string(payload),
			); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *ClickHouse) ListRuntime(ctx context.Context, query process.Query) ([]process.Event, error) {
	if query.Limit < 1 || query.Limit > 501 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	from, through := eventTimeBounds(query.From, query.Through)
	params := queries.ListRuntimeEventsParams{
		FromUs:          from,
		ThroughUs:       through,
		FilterCluster:   query.ClusterID,
		FilterNamespace: query.Namespace,
		FilterPod:       query.Pod,
		FilterContainer: query.Container,
		FilterType:      string(query.Type),
		FilterExecID:    query.ExecID,
		PageLimit:       uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs = key.OccurredUS
		params.CursorCluster = key.ClusterID
		params.CursorNode = key.Node
		params.CursorExecID = key.ExecID
		params.CursorType = string(key.Type)
	}

	payloads, err := db.queries.ListRuntimeEvents(ctx, params)
	if err != nil {
		return nil, err
	}

	return decodeProcessEvents(payloads)
}

func decodeProcessEvents(payloads []string) ([]process.Event, error) {
	records := make([]process.Event, 0, len(payloads))
	for _, payload := range payloads {
		var record process.Event
		if err := json.Unmarshal([]byte(payload), &record); err != nil {
			return nil, errors.New("invalid stored runtime event")
		}
		records = append(records, record)
	}
	return records, nil
}

func (db *ClickHouse) FindRuntimeEvents(ctx context.Context, clusterID string, keys []process.Key) ([]process.Event, error) {
	params := queries.FindRuntimeEventsParams{ArgCluster: clusterID}
	for _, key := range keys {
		params.Times = append(params.Times, key.OccurredUS)
		params.Nodes = append(params.Nodes, key.Node)
		params.ExecIds = append(params.ExecIds, key.ExecID)
		params.Types = append(params.Types, string(key.Type))
	}

	payloads, err := db.queries.FindRuntimeEvents(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodeProcessEvents(payloads)
}
