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

func (db *ClickHouse) FindAccessEvent(ctx context.Context, organizationID, clusterID, auditID string) (audit.Event, error) {
	payload, err := db.queries.FindAccessEvent(ctx, queries.FindAccessEventParams{
		OrganizationID: organizationID,
		ArgCluster:     clusterID,
		ArgAuditID:     auditID,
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
		OrganizationID: search.OrganizationID,
		ArgCluster:     search.ClusterID,
		ArgNamespace:   search.Namespace,
		ArgPod:         search.Pod,
		ArgPodUid:      search.PodUID,
		ArgContainer:   search.Container,
		ArgFrom:        search.From.UnixMicro(),
		ArgThrough:     search.Through.UnixMicro(),
		ArgLimit:       search.Limit,
	})
	if err != nil {
		return nil, err
	}
	return decodeProcessEvents(payloads)
}

func (db *ClickHouse) HasCompetingExec(ctx context.Context, auditID string, search exec.Search, completedAfter time.Time) (bool, error) {
	count, err := db.queries.CountCompetingExec(ctx, queries.CountCompetingExecParams{
		OrganizationID:    search.OrganizationID,
		ArgCluster:        search.ClusterID,
		ArgNamespace:      search.Namespace,
		ArgAuditID:        auditID,
		ArgPod:            search.Pod,
		ArgPodUid:         search.PodUID,
		ArgContainer:      search.Container,
		ArgFrom:           search.From.UnixMicro(),
		ArgThrough:        search.Through.UnixMicro(),
		ArgCompletedAfter: completedAfter.UnixMicro(),
	})
	return count != 0, err
}
