package service

import (
	"context"
	"slices"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
)

type Store interface {
	InsertAudit(context.Context, []audit.Event) error
	ListAudit(context.Context, audit.Query) ([]audit.Event, error)
}

type Service struct {
	store    Store
	timeouts event.StoreTimeouts
}

func New(store Store, timeouts event.StoreTimeouts) *Service {
	return &Service{store: store, timeouts: timeouts}
}

func (s *Service) Ingest(ctx context.Context, clusterID uuid.UUID, events []audit.Event) error {
	if clusterID == uuid.Nil() {
		return event.ErrInvalidPayload
	}

	id := clusterID.String()
	records := slices.Clone(events)
	for i := range records {
		records[i].ClusterID = id
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	return s.store.InsertAudit(ctx, records)
}

func (s *Service) List(ctx context.Context, query audit.Query) (event.Page[audit.Event, audit.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListAudit(ctx, query)
	if err != nil {
		return event.Page[audit.Event, audit.Key]{}, err
	}
	return event.PageFrom(records, limit, audit.Event.CursorKey), nil
}
