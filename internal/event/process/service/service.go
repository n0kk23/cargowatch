package service

import (
	"context"
	"fmt"
	"io"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/process/tetragon"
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

type IngestResult struct {
	Accepted int                  `json:"accepted"`
	Filtered int                  `json:"filtered"`
	Rejected []tetragon.Rejection `json:"rejected"`
}

func (s *Service) Ingest(ctx context.Context, cluster event.Cluster, input io.Reader, maxLineBytes int) (IngestResult, error) {
	batch, err := tetragon.Read(input, cluster.ClusterID, maxLineBytes)
	if err != nil {
		return IngestResult{}, fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}

	if len(batch.Records) != 0 {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := s.store.InsertRuntime(ctx, cluster.OrganizationID, batch.Records); err != nil {
			return IngestResult{}, err
		}
	}
	return IngestResult{Accepted: len(batch.Records), Filtered: batch.Filtered, Rejected: batch.Rejected}, nil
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
