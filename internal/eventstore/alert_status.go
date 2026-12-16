package eventstore

import (
	"context"
	_ "embed"
	"errors"
	"strings"
	"time"
	"uuid"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/cluster"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/12_alert_statuses/update.sql
var updateAlertStatusSQL string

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
	if _, err := db.findCluster(ctx, id); err != nil {
		if errors.Is(err, cluster.ErrClusterNotFound) {
			return alert.State{}, alert.ErrAlertNotFound
		}
		return alert.State{}, err
	}
	for ctx.Err() == nil {
		state, err := db.changeAlertStatus(ctx, id, digest, status, actor)
		if !keeperConflict(err) {
			return state, err
		}
	}
	return alert.State{}, ctx.Err()
}

func (db *ClickHouse) changeAlertStatus(ctx context.Context, id uuid.UUID, digest string, status alert.Status, actor *uuid.UUID) (alert.State, error) {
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

	now := time.Now().UTC().Truncate(time.Microsecond)
	key := id.String() + ":" + digest
	actorID := ""
	if actor != nil {
		actorID = actor.String()
	}

	if current.Status == "" {
		err = db.queries.WriteAlertStatus(ctx, queries.WriteAlertStatusParams{
			Key:         key,
			ClusterID:   id.String(),
			AlertDigest: digest,
			Status:      string(status),
			ChangedUs:   now.UnixMicro(),
			Actor:       actorID,
			Version:     1,
		})
	} else {
		_, err = db.conn.ExecContext(ctx, updateAlertStatusSQL,
			clickhouse.Named("key", key),
			clickhouse.Named("expected_status", string(current.Status)),
			clickhouse.Named("status", string(status)),
			clickhouse.Named("changed_us", now.UnixMicro()),
			clickhouse.Named("actor", actorID),
		)
	}
	if err != nil {
		return alert.State{}, err
	}
	return alert.State{Status: status, StatusChangedAt: &now, StatusChangedBy: actor}, nil
}
