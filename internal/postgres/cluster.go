package postgres

import (
	"context"
	"database/sql"

	"github.com/google/uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/postgres/queries"
)

type ClusterStore struct {
	queries *queries.Queries
}

func NewClusterStore(db *sql.DB) *ClusterStore {
	return &ClusterStore{queries: queries.New(db)}
}

func (s *ClusterStore) CreateCluster(ctx context.Context) (cluster.Cluster, error) {
	row, err := s.queries.CreateCluster(ctx)
	return cluster.Cluster(row), err
}

func (s *ClusterStore) ListClusters(ctx context.Context) ([]cluster.Cluster, error) {
	rows, err := s.queries.ListClusters(ctx)
	if err != nil {
		return nil, err
	}

	clusters := make([]cluster.Cluster, len(rows))
	for i, row := range rows {
		clusters[i] = cluster.Cluster(row)
	}
	return clusters, nil
}

func (s *ClusterStore) SetClusterEnabled(ctx context.Context, clusterID uuid.UUID, isEnabled bool, expectedVersion int64) error {
	result, err := s.queries.SetClusterEnabled(ctx, queries.SetClusterEnabledParams{
		IsEnabled:       isEnabled,
		ID:              clusterID,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	if result.Applied {
		return nil
	}
	if result.Found {
		return cluster.ErrVersionConflict
	}
	return cluster.ErrClusterNotFound
}

func (s *ClusterStore) IsClusterEnabled(ctx context.Context, clusterID uuid.UUID) (bool, error) {
	return s.queries.IsClusterEnabled(ctx, clusterID)
}
