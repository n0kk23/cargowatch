package service

import (
	"context"
	"slices"
	"time"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process"
)

type Store interface {
	InsertRuntime(context.Context, []process.Event) error
	ListRuntime(context.Context, process.Query) ([]process.Event, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) Ingest(ctx context.Context, clusterID uuid.UUID, events []process.Event) error {
	if clusterID == uuid.Nil() {
		return event.ErrInvalidPayload
	}
	if len(events) == 0 {
		return nil
	}

	id := clusterID.String()
	records := slices.Clone(events)
	for i := range records {
		records[i].ClusterID = id
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertRuntime(ctx, records)
}

func (s *Service) List(ctx context.Context, query process.Query) (event.Page[process.Event, process.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListRuntime(ctx, query)
	if err != nil {
		return event.Page[process.Event, process.Key]{}, err
	}
	return event.PageFrom(records, limit, process.Event.CursorKey), nil
}
