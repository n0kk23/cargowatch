package service

import (
	"context"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/cluster"
)

type Store interface {
	CreateCluster(context.Context) (cluster.Cluster, error)
	ListClusters(context.Context) ([]cluster.Cluster, error)
	SetClusterEnabled(context.Context, uuid.UUID, bool, int64) error
	IsClusterEnabled(context.Context, uuid.UUID) (bool, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) CreateCluster(ctx context.Context) (cluster.Cluster, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.CreateCluster(ctx)
}

func (s *Service) ListClusters(ctx context.Context) ([]cluster.Cluster, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.ListClusters(ctx)
}

func (s *Service) SetClusterEnabled(ctx context.Context, clusterID uuid.UUID, enabled bool, version int64) error {
	if version < 1 {
		return cluster.ErrInvalidVersion
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.SetClusterEnabled(ctx, clusterID, enabled, version)
}

func (s *Service) IsClusterEnabled(ctx context.Context, rawID string) (bool, error) {
	id, err := uuid.Parse(rawID)
	if err != nil || id == uuid.Nil || id.String() != rawID {
		return false, nil
	}

	return s.store.IsClusterEnabled(ctx, id)
}
