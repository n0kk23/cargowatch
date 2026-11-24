package eventstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"cargowatch/internal/audit"
	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service/eventstore/queries"
	"cargowatch/internal/service/execmatch"
)

func (db *ClickHouse) FindAccessEvent(ctx context.Context, clusterID, auditID string) (audit.AccessEvent, error) {
	payload, err := db.queries.FindAccessEvent(ctx, queries.FindAccessEventParams{
		ArgCluster: clusterID,
		ArgAuditID: auditID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return audit.AccessEvent{}, execmatch.ErrEventNotFound
	}
	if err != nil {
		return audit.AccessEvent{}, err
	}

	var event audit.AccessEvent
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		return audit.AccessEvent{}, errors.New("invalid stored audit event")
	}
	return event, nil
}

func (db *ClickHouse) FindExecProcesses(ctx context.Context, search execmatch.Search) ([]runtimeevent.ProcessEvent, error) {
	payloads, err := db.queries.FindExecProcesses(ctx, queries.FindExecProcessesParams{
		ArgCluster:   search.ClusterID,
		ArgNamespace: search.Namespace,
		ArgPod:       search.Pod,
		ArgPodUid:    search.PodUID,
		ArgContainer: search.Container,
		ArgFrom:      search.From.UnixMicro(),
		ArgThrough:   search.Through.UnixMicro(),
		ArgLimit:     search.Limit,
	})
	if err != nil {
		return nil, err
	}
	return decodeProcessEvents(payloads)
}

func (db *ClickHouse) HasCompetingExec(ctx context.Context, auditID string, search execmatch.Search) (bool, error) {
	count, err := db.queries.CountCompetingExec(ctx, queries.CountCompetingExecParams{
		ArgCluster:   search.ClusterID,
		ArgNamespace: search.Namespace,
		ArgAuditID:   auditID,
		ArgPod:       search.Pod,
		ArgPodUid:    search.PodUID,
		ArgContainer: search.Container,
		ArgFrom:      search.From.UnixMicro(),
		ArgThrough:   search.Through.UnixMicro(),
	})
	return count != 0, err
}
