package auditsvc

import (
	"context"
	"fmt"
	"io"
	"time"

	"cargowatch/internal/audit"
	"cargowatch/internal/service"
)

type Store interface {
	Insert(context.Context, []audit.AccessEvent) error
	List(context.Context, Query) ([]audit.AccessEvent, error)
}

type Service struct {
	store     Store
	clusterID string
}

func New(store Store, clusterID string) *Service {
	return &Service{store: store, clusterID: clusterID}
}

func (s *Service) Ingest(ctx context.Context, input io.Reader) error {
	records, err := audit.ReadWebhook(input, s.clusterID)
	if err != nil {
		return fmt.Errorf("%w: %w", service.ErrInvalidPayload, err)
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.Insert(ctx, records)
}

func (s *Service) List(ctx context.Context, query Query) (service.Page[audit.AccessEvent, Key], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.List(ctx, query)
	if err != nil {
		return service.Page[audit.AccessEvent, Key]{}, err
	}
	return service.PageFrom(records, limit, KeyOf), nil
}
