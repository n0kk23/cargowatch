package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"cargowatch/internal/cluster"
	"cargowatch/internal/postgres/queries"
)

type ClusterStore struct {
	queries *queries.Queries
}

func NewClusterStore(db *sql.DB) *ClusterStore {
	return &ClusterStore{queries: queries.New(db)}
}

func (s *ClusterStore) CreateCluster(ctx context.Context, organizationID uuid.UUID) (cluster.Cluster, error) {
	row, err := s.queries.CreateCluster(ctx, organizationID)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.ConstraintName == "kubernetes_clusters_organization_id_fkey" {
		return cluster.Cluster{}, cluster.ErrOrganizationNotFound
	}
	return cluster.Cluster(row), err
}

func (s *ClusterStore) ListClusters(ctx context.Context, organizationID uuid.UUID) ([]cluster.Cluster, error) {
	rows, err := s.queries.ListClusters(ctx, organizationID)
	if err != nil {
		return nil, err
	}

	clusters := make([]cluster.Cluster, len(rows))
	for i, row := range rows {
		clusters[i] = cluster.Cluster(row)
	}
	return clusters, nil
}

func (s *ClusterStore) SetClusterEnabled(ctx context.Context, organizationID, clusterID uuid.UUID, isEnabled bool, expectedVersion int64) error {
	result, err := s.queries.SetClusterEnabled(ctx, queries.SetClusterEnabledParams{
		IsEnabled:       isEnabled,
		OrganizationID:  organizationID,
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

func (s *ClusterStore) FindEnabledClusterOrganization(ctx context.Context, clusterID string) (string, error) {
	id, err := uuid.Parse(clusterID)
	if err != nil || id.String() != clusterID {
		return "", nil
	}
	organizationID, err := s.queries.FindEnabledClusterOrganization(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return organizationID, err
}
