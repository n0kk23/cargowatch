package eventstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) FindAccessEvent(ctx context.Context, clusterID, auditID string) (audit.Event, error) {
	payload, err := db.queries.FindAccessEvent(ctx, queries.FindAccessEventParams{
		ArgCluster: clusterID,
		ArgAuditID: auditID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return audit.Event{}, exec.ErrEventNotFound
	}
	if err != nil {
		return audit.Event{}, err
	}

	var event audit.Event
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		return audit.Event{}, errors.New("invalid stored audit event")
	}
	return event, nil
}

func (db *ClickHouse) FindExecProcesses(ctx context.Context, search exec.Search) ([]process.Event, error) {
	payloads, err := db.queries.FindExecProcesses(ctx, queries.FindExecProcessesParams{
		ArgCluster:   search.ClusterID,
		ArgNamespace: search.Namespace,
		ArgPod:       search.Pod,
		ArgPodUid:    search.PodUID,
		ArgContainer: search.Container,
		ArgFrom:      search.From.UnixMicro(),
		ArgThrough:   search.Through.UnixMicro(),
		ArgLimit:     search.Limit,
		ArgSequence:  search.Sequence,
	})
	if err != nil {
		return nil, err
	}
	return decodeProcessEvents(payloads)
}

func (db *ClickHouse) HasCompetingExec(ctx context.Context, auditID string, search exec.Search, completedAfter time.Time) (bool, error) {
	count, err := db.queries.CountCompetingExec(ctx, queries.CountCompetingExecParams{
		ArgCluster:        search.ClusterID,
		ArgNamespace:      search.Namespace,
		ArgAuditID:        auditID,
		ArgPod:            search.Pod,
		ArgPodUid:         search.PodUID,
		ArgContainer:      search.Container,
		ArgFrom:           search.From.UnixMicro(),
		ArgThrough:        search.Through.UnixMicro(),
		ArgCompletedAfter: completedAfter.UnixMicro(),
		ArgSequence:       search.Sequence,
	})
	return count != 0, err
}

func (db *ClickHouse) FindSequenceAudits(ctx context.Context, search exec.Search) ([]audit.Event, error) {
	payloads, err := db.queries.FindSequenceAudits(ctx, queries.FindSequenceAuditsParams{
		ArgCluster:   search.ClusterID,
		ArgNamespace: search.Namespace,
		ArgPod:       search.Pod,
		ArgFrom:      search.From.UnixMicro(),
		ArgThrough:   search.Through.UnixMicro(),
	})
	if err != nil {
		return nil, err
	}
	return decodeAuditEvents(payloads)
}
