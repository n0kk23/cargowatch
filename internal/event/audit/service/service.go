package service

import (
	"context"
	"slices"
	"strings"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
)

type Store interface {
	InsertAudit(context.Context, string, []audit.Event) error
	ListAudit(context.Context, audit.Query) ([]audit.Event, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) Ingest(ctx context.Context, cluster event.Cluster, events []audit.Event) error {
	clusterID := strings.TrimSpace(cluster.ClusterID)
	if cluster.OrganizationID == "" || clusterID == "" {
		return event.ErrInvalidPayload
	}

	records := slices.Clone(events)
	for i := range records {
		records[i].ClusterID = clusterID
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.store.InsertAudit(ctx, cluster.OrganizationID, records)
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
