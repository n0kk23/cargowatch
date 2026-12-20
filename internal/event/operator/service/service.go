package service

import (
	"context"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/operator"
)

type Store interface {
	ListOperatorActions(context.Context, operator.Query) ([]operator.Event, error)
}

type Service struct {
	store   Store
	timeout time.Duration
}

func New(store Store, timeout time.Duration) *Service {
	return &Service{store: store, timeout: timeout}
}

func (s *Service) List(ctx context.Context, q operator.Query) (event.Page[operator.Event, operator.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	limit := q.Limit
	q.Limit++
	records, err := s.store.ListOperatorActions(ctx, q)
	if err != nil {
		return event.Page[operator.Event, operator.Key]{}, err
	}
	return event.PageFrom(records, limit, operator.Event.CursorKey), nil
}
