package service

import (
	"context"
	"time"
	"uuid"

	"cargowatch/internal/event/alert"
)

const statusTimeout = 5 * time.Second

func (s *Service) UpdateStatus(ctx context.Context, clusterID uuid.UUID, key alert.Key, status alert.Status, actor *uuid.UUID) (alert.State, error) {
	if status != alert.Acknowledged && status != alert.Resolved {
		return alert.State{}, alert.ErrStatusConflict
	}
	if s.statuses == nil {
		return alert.State{}, alert.ErrStatusUnavailable
	}

	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()

	exists, err := s.store.AlertExists(ctx, clusterID.String(), key)
	if err != nil {
		return alert.State{}, err
	}
	if !exists {
		return alert.State{}, alert.ErrAlertNotFound
	}
	return s.statuses.SetAlertStatus(ctx, clusterID, key.ID().Digest(), status, actor)
}

func (s *Service) attachStatuses(ctx context.Context, clusterID string, records []alert.Event) error {
	digests := make([]string, len(records))
	for i := range records {
		record := &records[i]
		record.ID = record.CursorKey().ID()
		record.Status = alert.Open
		digests[i] = record.ID.Digest()
	}
	if len(digests) == 0 || s.statuses == nil {
		return nil
	}

	cluster, err := uuid.Parse(clusterID)
	if err != nil {
		return err
	}
	states, err := s.statuses.ListAlertStatuses(ctx, cluster, digests)
	if err != nil {
		return err
	}
	for i, digest := range digests {
		if state, found := states[digest]; found {
			records[i].State = state
		}
	}
	return nil
}
