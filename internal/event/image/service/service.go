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
	InsertImages(context.Context, []image.Event) error
	ListImages(context.Context, image.Query) ([]image.Event, error)
}

type Service struct {
	store     Store
	clusterID string
}

func New(store Store, clusterID string) *Service {
	return &Service{store: store, clusterID: clusterID}
}

func (s *Service) Ingest(ctx context.Context, input io.Reader) error {
	events, err := observation.Read(input, s.clusterID)
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertImages(ctx, events)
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
