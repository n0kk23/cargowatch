package service

import (
	"context"
	"slices"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process"
)

type Store interface {
	InsertRuntime(context.Context, string, []process.Event) error
	ListRuntime(context.Context, process.Query) ([]process.Event, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) Ingest(ctx context.Context, cluster event.Cluster, events []process.Event) error {
	if cluster.OrganizationID == "" || cluster.ClusterID == "" {
		return event.ErrInvalidPayload
	}
	if len(events) == 0 {
		return nil
	}

	records := slices.Clone(events)
	for i := range records {
		records[i].ClusterID = cluster.ClusterID
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertRuntime(ctx, cluster.OrganizationID, records)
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
