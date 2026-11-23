package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service/eventstore/queries"
	"cargowatch/internal/service/runtimesvc"
)

//go:embed runtime_schema.sql
var runtimeSchema string

//go:embed runtime_insert.sql
var runtimeInsert string

func (db *ClickHouse) InsertRuntime(ctx context.Context, records []runtimeevent.ProcessEvent) error {
	if len(records) == 0 {
		return nil
	}

	return db.writeBatch(ctx, runtimeInsert, func(statement *sql.Stmt) error {
		for _, record := range records {
			payload, err := json.Marshal(record)
			if err != nil {
				return err
			}

			key := runtimesvc.KeyOf(record)
			if _, err := statement.ExecContext(ctx, key.OccurredUS, key.ClusterID, key.Node, key.ExecID, key.Type,
				record.Namespace, record.Pod, record.Container, string(payload)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *ClickHouse) ListRuntime(ctx context.Context, query runtimesvc.Query) ([]runtimeevent.ProcessEvent, error) {
	if query.Limit < 1 || query.Limit > 501 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	params := queries.ListRuntimeEventsParams{
		FilterCluster:   query.ClusterID,
		FilterNamespace: query.Namespace,
		FilterPod:       query.Pod,
		FilterContainer: query.Container,
		FilterType:      query.Type,
		FilterExecID:    query.ExecID,
		PageLimit:       uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs = key.OccurredUS
		params.CursorCluster = key.ClusterID
		params.CursorNode = key.Node
		params.CursorExecID = key.ExecID
		params.CursorType = key.Type
	}

	payloads, err := db.queries.ListRuntimeEvents(ctx, params)
	if err != nil {
		return nil, err
	}

	return decodeProcessEvents(payloads)
}

func decodeProcessEvents(payloads []string) ([]runtimeevent.ProcessEvent, error) {
	records := make([]runtimeevent.ProcessEvent, 0, len(payloads))
	for _, payload := range payloads {
		var record runtimeevent.ProcessEvent
		if err := json.Unmarshal([]byte(payload), &record); err != nil {
			return nil, errors.New("invalid stored runtime event")
		}
		records = append(records, record)
	}
	return records, nil
}
