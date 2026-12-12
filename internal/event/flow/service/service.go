package service

import (
	"context"
	"time"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/flow"
)

const (
	writeTimeout = 10 * time.Second
	readTimeout  = 5 * time.Second
)

type Store interface {
	InsertFlows(context.Context, []flow.Event) error
	ListFlows(context.Context, flow.Query) ([]flow.Event, error)
}

type Service struct{ store Store }

func New(store Store) *Service { return &Service{store: store} }

func (s *Service) Ingest(ctx context.Context, clusterID uuid.UUID, observations []flow.Observation) error {
	if clusterID == uuid.Nil() || len(observations) == 0 {
		return event.ErrInvalidPayload
	}

	id := clusterID.String()
	records := make([]flow.Event, len(observations))
	for i, observation := range observations {
		records[i] = flow.Event{ClusterID: id, Observation: observation}
	}

	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return s.store.InsertFlows(ctx, records)
}

func (s *Service) List(ctx context.Context, query flow.Query) (event.Page[flow.Event, flow.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListFlows(ctx, query)
	if err != nil {
		return event.Page[flow.Event, flow.Key]{}, err
	}
	return event.PageFrom(records, limit, flow.Event.CursorKey), nil
}
