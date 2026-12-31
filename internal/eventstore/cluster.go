package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"time"
	"uuid"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/cluster"
	"cargowatch/internal/eventstore/queries"
	ingestservice "cargowatch/internal/ingest/service"
)

//go:embed sql/10_cluster_registry/update.sql
var updateClusterSQL string

func (db *ClickHouse) CreateCluster(ctx context.Context, name string) (cluster.Cluster, error) {
	now := time.Now().UTC().Truncate(time.Second)
	record := cluster.Cluster{
		ID:        uuid.NewV4(),
		Name:      name,
		IsEnabled: true,
		Version:   1,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := db.queries.CreateCluster(ctx, queries.CreateClusterParams{
		ID:        record.ID.String(),
		Name:      record.Name,
		IsEnabled: record.IsEnabled,
		Version:   record.Version,
		CreatedAt: record.CreatedAt,
		UpdatedAt: record.UpdatedAt,
	}); err != nil {
		return cluster.Cluster{}, err
	}
	return record, nil
}

func (db *ClickHouse) findCluster(ctx context.Context, id uuid.UUID) (cluster.Cluster, error) {
	row, err := db.queries.FindCluster(ctx, queries.FindClusterParams{ClusterID: id.String()})
	if errors.Is(err, sql.ErrNoRows) {
		return cluster.Cluster{}, cluster.ErrClusterNotFound
	}
	if err != nil {
		return cluster.Cluster{}, err
	}

	return cluster.Cluster{
		ID:        id,
		Name:      row.Name,
		IsEnabled: row.IsEnabled,
		Version:   row.Version,
		CreatedAt: row.CreatedAt.UTC(),
		UpdatedAt: row.UpdatedAt.UTC(),
	}, nil
}

func (db *ClickHouse) ListClusters(ctx context.Context) ([]cluster.Cluster, error) {
	rows, err := db.queries.ListClusters(ctx)
	if err != nil {
		return nil, err
	}

	clusters := make([]cluster.Cluster, 0, len(rows))
	positions := make(map[string]int, len(rows))
	for _, row := range rows {
		id, err := uuid.Parse(row.ID)
		if err != nil {
			return nil, err
		}

		positions[row.ID] = len(clusters)
		clusters = append(clusters, cluster.Cluster{
			ID:        id,
			Name:      row.Name,
			IsEnabled: row.IsEnabled,
			Version:   row.Version,
			CreatedAt: row.CreatedAt.UTC(),
			UpdatedAt: row.UpdatedAt.UTC(),
		})
	}
	if len(clusters) == 0 {
		return clusters, nil
	}

	reports, err := db.queries.ListReadyReports(ctx)
	if err != nil {
		return nil, err
	}
	enabled, err := db.queries.ListEnabledAgents(ctx)
	if err != nil {
		return nil, err
	}
	agentClusters := make(map[string]string, len(enabled))
	for _, agent := range enabled {
		agentClusters[agent.AgentID] = agent.ClusterID
	}
	for _, row := range reports {
		position, found := positions[row.ClusterID]
		if !found {
			continue
		}
		agentID, err := uuid.Parse(row.AgentID)
		if err != nil {
			return nil, err
		}

		record := &clusters[position]
		first := time.UnixMicro(row.FirstReportedUs).UTC()
		if record.FirstReadyAt == nil || first.Before(*record.FirstReadyAt) {
			record.FirstReadyAt = &first
		}
		if agentClusters[row.AgentID] != row.ClusterID {
			continue
		}
		var diagnostics *ingestservice.CollectorDiagnostics
		if row.HasDiagnostics {
			diagnostics = &ingestservice.CollectorDiagnostics{
				QueueBytes:   row.QueueBytes,
				QueueBatches: row.QueueBatches,
			}
			if row.UnacknowledgedSeconds.Valid {
				diagnostics.UnacknowledgedSeconds = &row.UnacknowledgedSeconds.Int64
			}
			if row.DiscardedRecords.Valid {
				diagnostics.DiscardedRecords = &row.DiscardedRecords.Int64
			}
		}
		record.AgentSources = append(record.AgentSources, cluster.AgentSource{
			AgentID:               agentID,
			NodeName:              row.NodeName,
			Source:                ingestservice.Source(row.Source),
			AgentVersion:          row.AgentVersion,
			ReportedAt:            time.UnixMicro(row.ReportedUs).UTC(),
			ReportIntervalSeconds: row.ReportIntervalSeconds,
			Diagnostics:           diagnostics,
		})
	}

	// The latest source timestamp is also the cluster-wide processing timestamp.
	progress, err := db.queries.ListSourceProgress(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range progress {
		position, found := positions[row.ClusterID]
		if !found {
			continue
		}

		record := &clusters[position]
		processed := time.UnixMicro(row.ProcessedUs).UTC()
		if record.LastProcessedBatchAt == nil || processed.After(*record.LastProcessedBatchAt) {
			record.LastProcessedBatchAt = &processed
		}
		record.SourceProgress = append(record.SourceProgress, cluster.SourceProgress{
			Source:               ingestservice.Source(row.Source),
			LastProcessedBatchAt: processed,
		})
	}
	return clusters, nil
}

func (db *ClickHouse) RecordProcessedBatch(ctx context.Context, id uuid.UUID, source ingestservice.Source) error {
	return db.queries.RecordSourceProgress(ctx, queries.RecordSourceProgressParams{
		ClusterID: id.String(),
		Source:    string(source),
	})
}

func (db *ClickHouse) SetClusterEnabled(ctx context.Context, id uuid.UUID, enabled bool, version int64) error {
	record, err := db.findCluster(ctx, id)
	if err != nil {
		return err
	}
	if version != record.Version {
		return cluster.ErrVersionConflict
	}

	return db.updateCluster(ctx, record, enabled, false)
}

func (db *ClickHouse) IsClusterEnabled(ctx context.Context, id uuid.UUID) (bool, error) {
	record, err := db.findCluster(ctx, id)
	if errors.Is(err, cluster.ErrClusterNotFound) {
		return false, nil
	}
	return record.IsEnabled, err
}

func (db *ClickHouse) DeleteCluster(ctx context.Context, id uuid.UUID) error {
	for ctx.Err() == nil {
		record, err := db.findCluster(ctx, id)
		if err != nil {
			return err
		}

		// Keep a tombstone so a delayed update cannot recreate a deleted UUID.
		if err := db.updateCluster(ctx, record, record.IsEnabled, true); !errors.Is(err, cluster.ErrVersionConflict) {
			return err
		}
	}
	return ctx.Err()
}

func (db *ClickHouse) updateCluster(ctx context.Context, record cluster.Cluster, enabled, deleted bool) error {
	_, err := db.conn.ExecContext(ctx, updateClusterSQL,
		clickhouse.Named("id", record.ID.String()),
		clickhouse.Named("expected_version", record.Version),
		clickhouse.Named("is_enabled", enabled),
		clickhouse.Named("is_deleted", deleted),
	)
	if keeperConflict(err) {
		return cluster.ErrVersionConflict
	}
	return err
}

func (db *ClickHouse) CheckRegistry(ctx context.Context) error {
	if err := db.queries.CheckRegistry(ctx); err != nil {
		return err
	}
	if err := db.queries.CheckAlertStatuses(ctx); err != nil {
		return err
	}
	// A LIMIT 0 schema probe does not contact Keeper. The nil UUID is never
	// registered and forces a point lookup without scanning the registry.
	_, err := db.queries.FindCluster(ctx, queries.FindClusterParams{ClusterID: uuid.Nil().String()})
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return nil
}
