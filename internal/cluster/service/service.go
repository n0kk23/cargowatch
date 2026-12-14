package service

import (
	"context"
	"strings"
	"time"
	"unicode"
	"uuid"

	"cargowatch/internal/cluster"
)

const (
	maxNameBytes   = 128             // bytes in a cluster display name
	DefaultTimeout = 2 * time.Second // time allowed for an administrative registry operation
)

type Store interface {
	CreateCluster(context.Context, string) (cluster.Cluster, error)
	ListClusters(context.Context) ([]cluster.Cluster, error)
	SetClusterEnabled(context.Context, uuid.UUID, bool, int64) error
	DeleteCluster(context.Context, uuid.UUID) error
	IsClusterEnabled(context.Context, uuid.UUID) (bool, error)
}

type Service struct {
	store   Store
	timeout time.Duration
}

func New(store Store, timeout time.Duration) *Service {
	return &Service{store: store, timeout: timeout}
}

func (s *Service) CreateCluster(ctx context.Context, name string) (cluster.Cluster, error) {
	if len(name) > maxNameBytes || strings.ContainsFunc(name, unicode.IsControl) || (name != "" && strings.TrimSpace(name) == "") {
		return cluster.Cluster{}, cluster.ErrInvalidName
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.CreateCluster(ctx, strings.TrimSpace(name))
}

func (s *Service) ListClusters(ctx context.Context) ([]cluster.Cluster, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.ListClusters(ctx)
}

func (s *Service) SetClusterEnabled(ctx context.Context, clusterID uuid.UUID, enabled bool, version int64) error {
	if version < 1 {
		return cluster.ErrInvalidVersion
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.SetClusterEnabled(ctx, clusterID, enabled, version)
}

func (s *Service) DeleteCluster(ctx context.Context, clusterID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.DeleteCluster(ctx, clusterID)
}

func (s *Service) IsClusterEnabled(ctx context.Context, clusterID uuid.UUID) (bool, error) {
	return s.store.IsClusterEnabled(ctx, clusterID)
}
