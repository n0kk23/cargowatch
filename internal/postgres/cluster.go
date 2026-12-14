package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
	"uuid"

	"cargowatch/internal/cluster"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres/queries"
)

type ClusterStore struct {
	queries *queries.Queries
}

type sourceProgressRow struct {
	Source               ingestservice.Source `json:"source"`
	LastProcessedBatchAt time.Time            `json:"last_processed_batch_at"`
}

func NewClusterStore(db *sql.DB) *ClusterStore {
	return &ClusterStore{queries: queries.New(db)}
}

func (s *ClusterStore) CreateCluster(ctx context.Context, name string) (cluster.Cluster, error) {
	row, err := s.queries.CreateCluster(ctx, name)
	if err != nil {
		return cluster.Cluster{}, err
	}
	return cluster.Cluster{
		ID:        row.ID,
		Name:      row.Name,
		IsEnabled: row.IsEnabled,
		Version:   row.Version,
		CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt,
	}, nil
}

func (s *ClusterStore) ListClusters(ctx context.Context) ([]cluster.Cluster, error) {
	rows, err := s.queries.ListClusters(ctx)
	if err != nil {
		return nil, err
	}

	clusters := make([]cluster.Cluster, 0)
	for _, row := range rows {
		if len(clusters) == 0 || clusters[len(clusters)-1].ID != row.ID {
			registered := cluster.Cluster{
				ID:        row.ID,
				Name:      row.Name,
				IsEnabled: row.IsEnabled,
				Version:   row.Version,
				CreatedAt: row.CreatedAt,
				UpdatedAt: row.UpdatedAt,
			}
			if row.FirstReadyAt.Valid {
				registered.FirstReadyAt = &row.FirstReadyAt.Time
			}
			if row.LastProcessedBatchAt.Valid {
				registered.LastProcessedBatchAt = &row.LastProcessedBatchAt.Time
			}
			var progress []sourceProgressRow
			if err := json.Unmarshal([]byte(row.SourceProgress), &progress); err != nil {
				return nil, fmt.Errorf("decode cluster ingest progress: %w", err)
			}
			for _, source := range progress {
				registered.SourceProgress = append(registered.SourceProgress, cluster.SourceProgress(source))
			}
			clusters = append(clusters, registered)
		}
		if row.AgentID != nil {
			var interval *int32
			if row.ReportIntervalSeconds.Valid {
				interval = &row.ReportIntervalSeconds.Int32
			}
			registered := &clusters[len(clusters)-1]
			registered.AgentSources = append(registered.AgentSources, cluster.AgentSource{
				AgentID:               *row.AgentID,
				NodeName:              row.NodeName.String,
				Source:                ingestservice.Source(row.Source.String),
				AgentVersion:          row.AgentVersion.String,
				ReportedAt:            row.ReportedAt.Time,
				ReportIntervalSeconds: interval,
			})
		}
	}
	return clusters, nil
}

func (s *ClusterStore) RecordProcessedBatch(ctx context.Context, clusterID uuid.UUID, source ingestservice.Source) error {
	return s.queries.RecordProcessedBatch(ctx, queries.RecordProcessedBatchParams{ClusterID: clusterID, Source: string(source)})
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

func (s *ClusterStore) DeleteCluster(ctx context.Context, clusterID uuid.UUID) error {
	deleted, err := s.queries.DeleteCluster(ctx, clusterID)
	if err != nil {
		return err
	}
	if deleted == 0 {
		return cluster.ErrClusterNotFound
	}
	return nil
}
