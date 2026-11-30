package service

import (
	"context"
	"fmt"
	"io"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/process/tetragon"
)

type Store interface {
	InsertRuntime(context.Context, []process.Event) error
	ListRuntime(context.Context, process.Query) ([]process.Event, error)
}

type Service struct {
	store     Store
	clusterID string
}

func New(store Store, clusterID string) *Service {
	return &Service{store: store, clusterID: clusterID}
}

func (s *Service) Ingest(ctx context.Context, input io.Reader, maxLineBytes int) error {
	records, err := tetragon.Read(input, s.clusterID, maxLineBytes)
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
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
	return event.PageFrom(records, limit, process.KeyOf), nil
}
