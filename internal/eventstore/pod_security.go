package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/09_pod_security/insert.sql
var podSecurityInsert string

func (db *ClickHouse) InsertPodSecurity(ctx context.Context, event podsecurity.Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	key := event.CursorKey()
	return db.writeBatch(ctx, podSecurityInsert, func(statement *sql.Stmt) error {
		_, err := statement.ExecContext(ctx, event.ClusterID.String(), key.ObservedAtMicros, key.ID.String(), event.Namespace, event.PodUID, string(payload))
		return err
	})
}

func (db *ClickHouse) ListPodSecurity(ctx context.Context, query podsecurity.Query) ([]podsecurity.Event, error) {
	from, through := eventTimeBounds(query.From, query.Through)
	params := queries.ListPodSecurityEventsParams{
		FromUs:       from,
		ThroughUs:    through,
		ArgCluster:   query.ClusterID.String(),
		ArgNamespace: query.Namespace,
		ArgPodUid:    query.PodUID,
		PageLimit:    uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs = key.ObservedAtMicros
		params.CursorID = key.ID.String()
	}

	payloads, err := db.queries.ListPodSecurityEvents(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodePodSecurityEvents(payloads)
}

func (db *ClickHouse) FindPodSecurityEvents(ctx context.Context, clusterID string, keys []podsecurity.Key) ([]podsecurity.Event, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	params := queries.FindPodSecurityEventsParams{
		ArgCluster: clusterID,
		ArgFrom:    keys[0].ObservedAtMicros,
		ArgThrough: keys[0].ObservedAtMicros,
		ArgIds:     make([]string, 0, len(keys)),
		ArgTimes:   make([]int64, 0, len(keys)),
	}
	for _, key := range keys {
		params.ArgFrom = min(params.ArgFrom, key.ObservedAtMicros)
		params.ArgThrough = max(params.ArgThrough, key.ObservedAtMicros)
		params.ArgIds = append(params.ArgIds, key.ID.String())
		params.ArgTimes = append(params.ArgTimes, key.ObservedAtMicros)
	}

	payloads, err := db.queries.FindPodSecurityEvents(ctx, params)
	if err != nil {
		return nil, err
	}
	return decodePodSecurityEvents(payloads)
}

func decodePodSecurityEvents(payloads []string) ([]podsecurity.Event, error) {
	events := make([]podsecurity.Event, 0, len(payloads))
	for _, payload := range payloads {
		var event podsecurity.Event
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			return nil, errors.New("invalid stored Pod security observation")
		}
		events = append(events, event)
	}
	return events, nil
}
