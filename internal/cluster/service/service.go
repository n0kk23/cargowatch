package service

import (
	"context"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/cluster"
)

type Store interface {
	CreateCluster(context.Context, uuid.UUID) (cluster.Cluster, error)
	ListClusters(context.Context, uuid.UUID) ([]cluster.Cluster, error)
	SetClusterEnabled(context.Context, uuid.UUID, uuid.UUID, bool, int64) error
	FindEnabledClusterOrganization(context.Context, uuid.UUID) (string, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) CreateCluster(ctx context.Context, organizationID uuid.UUID) (cluster.Cluster, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.CreateCluster(ctx, organizationID)
}

func (s *Service) ListClusters(ctx context.Context, organizationID uuid.UUID) ([]cluster.Cluster, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.ListClusters(ctx, organizationID)
}

func (s *Service) SetClusterEnabled(ctx context.Context, organizationID, clusterID uuid.UUID, enabled bool, version int64) error {
	if version < 1 {
		return cluster.ErrInvalidVersion
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.SetClusterEnabled(ctx, organizationID, clusterID, enabled, version)
}

func (s *Service) FindEnabledClusterOrganization(ctx context.Context, rawID string) (string, error) {
	id, err := uuid.Parse(rawID)
	if err != nil || id == uuid.Nil || id.String() != rawID {
		return "", nil
	}

	return s.store.FindEnabledClusterOrganization(ctx, id)
}
