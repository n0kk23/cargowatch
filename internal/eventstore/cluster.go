package eventstore

import (
	"context"
	"database/sql"
	"errors"
	"time"
	"uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/eventstore/queries"
	ingestservice "cargowatch/internal/ingest/service"
)

func (db *ClickHouse) CreateCluster(ctx context.Context, name string) (cluster.Cluster, error) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	record := cluster.Cluster{
		ID:        uuid.NewV4(),
		Name:      name,
		IsEnabled: true,
		Version:   1,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := db.writeCluster(ctx, record, false); err != nil {
		return cluster.Cluster{}, err
	}
	return record, nil
}

func (db *ClickHouse) writeCluster(ctx context.Context, record cluster.Cluster, deleted bool) error {
	return db.queries.WriteCluster(ctx, queries.WriteClusterParams{
		ID:        record.ID.String(),
		Name:      record.Name,
		IsEnabled: record.IsEnabled,
		Version:   record.Version,
		CreatedUs: record.CreatedAt.UnixMicro(),
		UpdatedUs: record.UpdatedAt.UnixMicro(),
		IsDeleted: deleted,
	})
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
		CreatedAt: time.UnixMicro(row.CreatedUs).UTC(),
		UpdatedAt: time.UnixMicro(row.UpdatedUs).UTC(),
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
			CreatedAt: time.UnixMicro(row.CreatedUs).UTC(),
			UpdatedAt: time.UnixMicro(row.UpdatedUs).UTC(),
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
	enabledAgents := make(map[string]struct{}, len(enabled))
	for _, id := range enabled {
		enabledAgents[id] = struct{}{}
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
		if _, enabled := enabledAgents[row.AgentID]; !enabled {
			continue
		}
		var interval *int32
		if row.ReportIntervalSeconds.Valid {
			interval = &row.ReportIntervalSeconds.Int32
		}
		record.AgentSources = append(record.AgentSources, cluster.AgentSource{
			AgentID:               agentID,
			NodeName:              row.NodeName,
			Source:                ingestservice.Source(row.Source),
			AgentVersion:          row.AgentVersion,
			ReportedAt:            time.UnixMicro(row.ReportedUs).UTC(),
			ReportIntervalSeconds: interval,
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
	if err := db.registryWrites.Acquire(ctx, 1); err != nil {
		return err
	}
	defer db.registryWrites.Release(1)

	record, err := db.findCluster(ctx, id)
	if err != nil {
		return err
	}
	if version != record.Version {
		return cluster.ErrVersionConflict
	}

	record.IsEnabled = enabled
	record.Version++
	record.UpdatedAt = time.Now().UTC()
	return db.writeCluster(ctx, record, false)
}

func (db *ClickHouse) IsClusterEnabled(ctx context.Context, id uuid.UUID) (bool, error) {
	record, err := db.findCluster(ctx, id)
	if errors.Is(err, cluster.ErrClusterNotFound) {
		return false, nil
	}
	return record.IsEnabled, err
}

func (db *ClickHouse) DeleteCluster(ctx context.Context, id uuid.UUID) error {
	if err := db.registryWrites.Acquire(ctx, 1); err != nil {
		return err
	}
	defer db.registryWrites.Release(1)

	record, err := db.findCluster(ctx, id)
	if err != nil {
		return err
	}

	// Cluster UUIDs are never reused. A tombstone hides all associated state in one write.
	record.Version++
	record.UpdatedAt = time.Now().UTC()
	return db.writeCluster(ctx, record, true)
}

func (db *ClickHouse) CheckRegistry(ctx context.Context) error {
	if err := db.queries.CheckRegistry(ctx); err != nil {
		return err
	}
	return db.queries.CheckAlertStatuses(ctx)
}
