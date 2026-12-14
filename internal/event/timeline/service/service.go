package service

import (
	"context"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/timeline"
)

type Store interface {
	ListPodTimeline(context.Context, timeline.Query) ([]timeline.Event, error)
}

type Service struct {
	store   Store
	timeout time.Duration
}

func New(store Store, timeout time.Duration) *Service {
	return &Service{store: store, timeout: timeout}
}

func (s *Service) List(ctx context.Context, query timeline.Query) (event.Page[timeline.Event, timeline.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListPodTimeline(ctx, query)
	if err != nil {
		return event.Page[timeline.Event, timeline.Key]{}, err
	}
	return event.PageFrom(records, limit, timeline.Event.CursorKey), nil
}
