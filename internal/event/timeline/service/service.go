package service

import (
	"context"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/timeline"
)

const readTimeout = 5 * time.Second

type Store interface {
	ListPodTimeline(context.Context, timeline.Query) ([]timeline.Event, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) List(ctx context.Context, query timeline.Query) (event.Page[timeline.Event, timeline.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListPodTimeline(ctx, query)
	if err != nil {
		return event.Page[timeline.Event, timeline.Key]{}, err
	}
	return event.PageFrom(records, limit, timeline.Event.CursorKey), nil
}
