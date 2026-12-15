package eventstore

import (
	"context"
	"errors"
	"strings"
	"time"
	"uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) ListAlertStatuses(ctx context.Context, id uuid.UUID, digests []string) (map[string]alert.State, error) {
	rows, err := db.queries.ListAlertStatuses(ctx, queries.ListAlertStatusesParams{
		ClusterID: id.String(),
		Digests:   strings.Join(digests, ","),
	})
	if err != nil {
		return nil, err
	}

	states := make(map[string]alert.State, len(rows))
	for _, row := range rows {
		changedAt := time.UnixMicro(row.ChangedUs).UTC()
		state := alert.State{Status: alert.Status(row.Status), StatusChangedAt: &changedAt}
		if row.Actor != "" {
			actor, err := uuid.Parse(row.Actor)
			if err != nil {
				return nil, err
			}
			state.StatusChangedBy = &actor
		}
		states[row.AlertDigest] = state
	}
	return states, nil
}

func (db *ClickHouse) SetAlertStatus(ctx context.Context, id uuid.UUID, digest string, status alert.Status, actor *uuid.UUID) (alert.State, error) {
	if err := db.registryWrites.Acquire(ctx, 1); err != nil {
		return alert.State{}, err
	}
	defer db.registryWrites.Release(1)

	if _, err := db.findCluster(ctx, id); err != nil {
		if errors.Is(err, cluster.ErrClusterNotFound) {
			return alert.State{}, alert.ErrAlertNotFound
		}
		return alert.State{}, err
	}
	states, err := db.ListAlertStatuses(ctx, id, []string{digest})
	if err != nil {
		return alert.State{}, err
	}
	current := states[digest]
	if current.Status == status && current.StatusChangedAt != nil {
		return current, nil
	}
	if !(status == alert.Acknowledged && current.Status == "" || status == alert.Resolved && current.Status == alert.Acknowledged) {
		return alert.State{}, alert.ErrStatusConflict
	}

	version, err := db.reserveStateVersions(ctx, 1)
	if err != nil {
		return alert.State{}, err
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	row := queries.WriteAlertStatusParams{
		ClusterID:   id.String(),
		AlertDigest: digest,
		Status:      string(status),
		ChangedUs:   now.UnixMicro(),
		Version:     version,
	}
	if actor != nil {
		row.Actor = actor.String()
	}
	if err := db.queries.WriteAlertStatus(ctx, row); err != nil {
		return alert.State{}, err
	}
	return alert.State{Status: status, StatusChangedAt: &now, StatusChangedBy: actor}, nil
}
