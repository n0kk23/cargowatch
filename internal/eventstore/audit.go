package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/01_kubernetes_audit/insert.sql
var auditInsert string

func (db *ClickHouse) InsertAudit(ctx context.Context, records []audit.Event) error {
	if len(records) == 0 {
		return nil
	}

	return db.writeBatch(ctx, auditInsert, func(statement *sql.Stmt) error {
		for _, record := range records {
			payload, err := json.Marshal(record)
			if err != nil {
				return err
			}
			namespace := ""
			if record.Target != nil {
				namespace = record.Target.Namespace
			}

			key := record.CursorKey()
			if _, err := statement.ExecContext(
				ctx,
				key.RequestedUS,
				key.ClusterID,
				key.AuditID,
				string(key.Stage),
				record.Actor.Username,
				namespace,
				string(record.Outcome),
				record.Verb,
				string(payload),
			); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *ClickHouse) ListAudit(ctx context.Context, query audit.Query) ([]audit.Event, error) {
	if query.Limit < 1 || query.Limit > 501 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	from, through := eventTimeBounds(query.From, query.Through)
	params := queries.ListEventsParams{
		FromUs:          from,
		ThroughUs:       through,
		FilterCluster:   query.ClusterID,
		FilterActor:     query.Actor,
		FilterNamespace: query.Namespace,
		FilterOutcome:   string(query.Outcome),
		FilterVerb:      query.Verb,
		PageLimit:       uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs = key.RequestedUS
		params.CursorCluster = key.ClusterID
		params.CursorAuditID = key.AuditID
		params.CursorStage = string(key.Stage)
	}

	payloads, err := db.queries.ListEvents(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodeAuditEvents(payloads)
}

func decodeAuditEvents(payloads []string) ([]audit.Event, error) {
	records := make([]audit.Event, 0, len(payloads))
	for _, payload := range payloads {
		var record audit.Event
		if err := json.Unmarshal([]byte(payload), &record); err != nil {
			return nil, errors.New("invalid stored audit event")
		}
		records = append(records, record)
	}
	return records, nil
}

func (db *ClickHouse) FindAuditEvents(ctx context.Context, clusterID string, keys []audit.Key) ([]audit.Event, error) {
	if len(keys) == 0 {
		return []audit.Event{}, nil
	}

	params := queries.FindAuditEventsParams{
		ArgCluster: clusterID,
		ArgFrom:    keys[0].RequestedUS,
		ArgThrough: keys[0].RequestedUS,
		ArgTimes:   make([]int64, 0, len(keys)),
		ArgIds:     make([]string, 0, len(keys)),
		ArgStages:  make([]string, 0, len(keys)),
	}
	for _, key := range keys {
		params.ArgFrom = min(params.ArgFrom, key.RequestedUS)
		params.ArgThrough = max(params.ArgThrough, key.RequestedUS)
		params.ArgTimes = append(params.ArgTimes, key.RequestedUS)
		params.ArgIds = append(params.ArgIds, key.AuditID)
		params.ArgStages = append(params.ArgStages, string(key.Stage))
	}

	payloads, err := db.queries.FindAuditEvents(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodeAuditEvents(payloads)
}
