package runtimesvc

import (
	"context"
	"fmt"
	"io"
	"time"

	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service"
)

type Store interface {
	InsertRuntime(context.Context, []runtimeevent.ProcessEvent) error
	ListRuntime(context.Context, Query) ([]runtimeevent.ProcessEvent, error)
}

type Service struct {
	store     Store
	clusterID string
}

func New(store Store, clusterID string) *Service {
	return &Service{store: store, clusterID: clusterID}
}

func (s *Service) Ingest(ctx context.Context, input io.Reader, maxLineBytes int) error {
	records, err := runtimeevent.ReadTetragon(input, s.clusterID, maxLineBytes)
	if err != nil {
		return fmt.Errorf("%w: %w", service.ErrInvalidPayload, err)
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertRuntime(ctx, records)
}

func (s *Service) List(ctx context.Context, query Query) (service.Page[runtimeevent.ProcessEvent, Key], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListRuntime(ctx, query)
	if err != nil {
		return service.Page[runtimeevent.ProcessEvent, Key]{}, err
	}
	return service.PageFrom(records, limit, KeyOf), nil
}
