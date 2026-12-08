package service

import (
	"context"
	"slices"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/image"
)

type Store interface {
	InsertImages(context.Context, string, []image.Event) error
	ListImages(context.Context, image.Query) ([]image.Event, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) Ingest(ctx context.Context, cluster event.Cluster, events []image.Event) error {
	if cluster.OrganizationID == "" || cluster.ClusterID == "" {
		return event.ErrInvalidPayload
	}

	records := slices.Clone(events)
	for i := range records {
		records[i].ClusterID = cluster.ClusterID
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertImages(ctx, cluster.OrganizationID, records)
}

func (s *Service) List(ctx context.Context, query image.Query) (event.Page[image.Event, image.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	limit := query.Limit
	query.Limit++
	events, err := s.store.ListImages(ctx, query)
	if err != nil {
		return event.Page[image.Event, image.Key]{}, err
	}
	return event.PageFrom(events, limit, image.KeyOf), nil
}
