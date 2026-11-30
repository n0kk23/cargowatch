package service

import (
	"context"
	"fmt"
	"io"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
)

type Store interface {
	InsertAudit(context.Context, []audit.Event) error
	ListAudit(context.Context, audit.Query) ([]audit.Event, error)
}

type Service struct {
	store     Store
	clusterID string
}

func New(store Store, clusterID string) *Service {
	return &Service{store: store, clusterID: clusterID}
}

func (s *Service) Ingest(ctx context.Context, input io.Reader) error {
	records, err := kubernetes.Read(input, s.clusterID)
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertAudit(ctx, records)
}

func (s *Service) List(ctx context.Context, query audit.Query) (event.Page[audit.Event, audit.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListAudit(ctx, query)
	if err != nil {
		return event.Page[audit.Event, audit.Key]{}, err
	}
	return event.PageFrom(records, limit, audit.KeyOf), nil
}
