package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"cargowatch/internal/event/alert"
	"cargowatch/internal/postgres/queries"
)

type AlertStatusStore struct {
	queries *queries.Queries
}

func NewAlertStatusStore(db *sql.DB) *AlertStatusStore {
	return &AlertStatusStore{queries: queries.New(db)}
}

func (s *AlertStatusStore) ListAlertStatuses(ctx context.Context, clusterID uuid.UUID, digests []string) (map[string]alert.State, error) {
	rows, err := s.queries.ListAlertStatuses(ctx, queries.ListAlertStatusesParams{
		ClusterID: clusterID,
		Digests:   strings.Join(digests, ","),
	})
	if err != nil {
		return nil, err
	}

	states := make(map[string]alert.State, len(rows))
	for _, row := range rows {
		state := alert.State{Status: alert.Acknowledged, StatusChangedAt: &row.AcknowledgedAt, StatusChangedBy: row.AcknowledgedBy}
		if row.ResolvedAt.Valid {
			state = alert.State{Status: alert.Resolved, StatusChangedAt: &row.ResolvedAt.Time, StatusChangedBy: row.ResolvedBy}
		}
		states[row.AlertDigest] = state
	}
	return states, nil
}

func (s *AlertStatusStore) SetAlertStatus(ctx context.Context, clusterID uuid.UUID, digest string, status alert.Status, actor *uuid.UUID) (alert.State, error) {
	var transitionErr error
	switch status {
	case alert.Acknowledged:
		result, err := s.queries.AcknowledgeAlert(ctx, queries.AcknowledgeAlertParams{ClusterID: clusterID, AlertDigest: digest, AcknowledgedBy: actor})
		if err == nil {
			return alert.State{Status: status, StatusChangedAt: &result.AcknowledgedAt, StatusChangedBy: result.AcknowledgedBy}, nil
		}
		if failure, ok := errors.AsType[*pgconn.PgError](err); ok && failure.ConstraintName == "alert_statuses_cluster_id_fkey" {
			return alert.State{}, alert.ErrAlertNotFound
		}
		transitionErr = err
	case alert.Resolved:
		result, err := s.queries.ResolveAlert(ctx, queries.ResolveAlertParams{ClusterID: clusterID, AlertDigest: digest, ResolvedBy: actor})
		if err == nil {
			return alert.State{Status: status, StatusChangedAt: &result.ChangedAt, StatusChangedBy: result.ResolvedBy}, nil
		}
		transitionErr = err
	default:
		return alert.State{}, alert.ErrStatusConflict
	}
	if !errors.Is(transitionErr, sql.ErrNoRows) {
		return alert.State{}, transitionErr
	}

	// Conditional writes preserve the first actor and timestamp on retries.
	states, err := s.ListAlertStatuses(ctx, clusterID, []string{digest})
	if err != nil {
		return alert.State{}, err
	}
	if state := states[digest]; state.Status == status {
		return state, nil
	}
	return alert.State{}, alert.ErrStatusConflict
}
