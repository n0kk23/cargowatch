package service

import (
	"context"
	"fmt"
	"io"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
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

func (s *Service) Ingest(ctx context.Context, cluster event.Cluster, input io.Reader) error {
	payload, err := observation.Read(input)
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}

	return s.IngestObservation(ctx, cluster, payload)
}

func (s *Service) IngestObservation(ctx context.Context, cluster event.Cluster, input observation.Input) error {
	events, err := input.Normalize(cluster.ClusterID)
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertImages(ctx, cluster.OrganizationID, events)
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
