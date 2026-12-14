package service

import (
	"context"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/flow"
)

type Store interface {
	InsertFlows(context.Context, []flow.Event) error
	ListFlows(context.Context, flow.Query) ([]flow.Event, error)
}

type Service struct {
	store    Store
	timeouts event.StoreTimeouts
}

func New(store Store, timeouts event.StoreTimeouts) *Service {
	return &Service{store: store, timeouts: timeouts}
}

func (s *Service) Ingest(ctx context.Context, clusterID uuid.UUID, observations []flow.Observation) error {
	if clusterID == uuid.Nil() || len(observations) == 0 {
		return event.ErrInvalidPayload
	}

	id := clusterID.String()
	records := make([]flow.Event, len(observations))
	for i, observation := range observations {
		records[i] = flow.Event{ClusterID: id, Observation: observation}
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	return s.store.InsertFlows(ctx, records)
}

func (s *Service) List(ctx context.Context, query flow.Query) (event.Page[flow.Event, flow.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListFlows(ctx, query)
	if err != nil {
		return event.Page[flow.Event, flow.Key]{}, err
	}
	return event.PageFrom(records, limit, flow.Event.CursorKey), nil
}
