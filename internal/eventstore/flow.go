package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"math"

	"cargowatch/internal/event/flow"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/07_network_flows/insert.sql
var flowInsert string

func (db *ClickHouse) InsertFlows(ctx context.Context, records []flow.Event) error {
	return db.writeBatch(ctx, flowInsert, func(statement *sql.Stmt) error {
		for _, record := range records {
			payload, err := json.Marshal(record)
			if err != nil {
				return err
			}

			key := record.CursorKey()
			_, err = statement.ExecContext(ctx, key.ClusterID, key.ObservedUS, key.ID,
				record.Source.Namespace, record.Source.PodName,
				record.Destination.Namespace, record.Destination.PodName,
				string(record.Protocol), string(record.Verdict), string(payload))
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *ClickHouse) ListFlows(ctx context.Context, query flow.Query) ([]flow.Event, error) {
	if query.Limit < 1 || query.Limit > flow.MaxPageSize+1 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	params := queries.ListNetworkFlowsParams{
		ClusterID:       query.ClusterID,
		FilterVerdict:   string(query.Verdict),
		FilterProtocol:  string(query.Protocol),
		FilterNamespace: query.Namespace,
		WithinNamespace: query.WithinNamespace,
		FilterPod:       query.Pod,
		FromUs:          math.MinInt64,
		ThroughUs:       math.MaxInt64,
		PageLimit:       uint64(query.Limit),
	}
	if query.From != nil {
		params.FromUs = query.From.UnixMicro()
	}
	if query.Through != nil {
		params.ThroughUs = query.Through.UnixMicro()
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs = key.ObservedUS
		params.CursorID = key.ID
	}

	payloads, err := db.queries.ListNetworkFlows(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodeFlowEvents(payloads)
}

func (db *ClickHouse) FindFlowEvents(ctx context.Context, clusterID string, keys []flow.Key) ([]flow.Event, error) {
	if len(keys) == 0 {
		return []flow.Event{}, nil
	}
	params := queries.FindFlowEventsParams{
		ArgCluster: clusterID,
		ArgFrom:    keys[0].ObservedUS,
		ArgThrough: keys[0].ObservedUS,
		ArgIds:     make([]string, 0, len(keys)),
		ArgTimes:   make([]int64, 0, len(keys)),
	}
	for _, key := range keys {
		params.ArgFrom = min(params.ArgFrom, key.ObservedUS)
		params.ArgThrough = max(params.ArgThrough, key.ObservedUS)
		params.ArgIds = append(params.ArgIds, key.ID)
		params.ArgTimes = append(params.ArgTimes, key.ObservedUS)
	}

	payloads, err := db.queries.FindFlowEvents(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodeFlowEvents(payloads)
}

func decodeFlowEvents(payloads []string) ([]flow.Event, error) {
	records := make([]flow.Event, len(payloads))
	for i, payload := range payloads {
		if err := json.Unmarshal([]byte(payload), &records[i]); err != nil {
			return nil, errors.New("invalid stored network flow")
		}
	}
	return records, nil
}
