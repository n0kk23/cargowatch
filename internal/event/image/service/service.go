package service

import (
	"context"
	"slices"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/image"
)

type Store interface {
	InsertImages(context.Context, []image.Event) error
	ListImages(context.Context, image.Query) ([]image.Event, error)
}

type Service struct {
	store    Store
	timeouts event.StoreTimeouts
}

func New(store Store, timeouts event.StoreTimeouts) *Service {
	return &Service{store: store, timeouts: timeouts}
}

func (s *Service) Ingest(ctx context.Context, clusterID uuid.UUID, events []image.Event) error {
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
	return s.store.InsertImages(ctx, records)
}

func (s *Service) List(ctx context.Context, query image.Query) (event.Page[image.Event, image.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()

	limit := query.Limit
	query.Limit++
	events, err := s.store.ListImages(ctx, query)
	if err != nil {
		return event.Page[image.Event, image.Key]{}, err
	}
	return event.PageFrom(events, limit, image.Event.CursorKey), nil
}
