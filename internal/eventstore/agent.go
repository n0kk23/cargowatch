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

func (db *ClickHouse) RegisterAgent(ctx context.Context, agentID ingestservice.AgentID, clusterID uuid.UUID) error {
	if err := db.registryWrites.Acquire(ctx, 1); err != nil {
		return err
	}
	defer db.registryWrites.Release(1)

	if _, err := db.findCluster(ctx, clusterID); err != nil {
		return err
	}
	agent := uuid.UUID(agentID).String()
	current, err := db.queries.FindAgentCluster(ctx, queries.FindAgentClusterParams{AgentID: agent})
	if err == nil {
		currentID, err := uuid.Parse(current)
		if err != nil {
			return err
		}
		if currentID == clusterID {
			return nil
		}
		if _, err := db.findCluster(ctx, currentID); !errors.Is(err, cluster.ErrClusterNotFound) {
			if err != nil {
				return err
			}
			return ingestservice.ErrAgentAlreadyBound
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	version, err := db.reserveStateVersions(ctx, 1)
	if err != nil {
		return err
	}

	return db.queries.WriteAgent(ctx, queries.WriteAgentParams{
		AgentID:   agent,
		ClusterID: clusterID.String(),
		IsEnabled: true,
		Version:   version,
	})
}

func (db *ClickHouse) FindEnabledAgentCluster(ctx context.Context, agentID ingestservice.AgentID) (uuid.UUID, error) {
	id, err := db.queries.FindEnabledAgentCluster(ctx, queries.FindEnabledAgentClusterParams{AgentID: uuid.UUID(agentID).String()})
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil(), nil
	}
	if err != nil {
		return uuid.Nil(), err
	}
	return uuid.Parse(id)
}

func (db *ClickHouse) RecordAgentReady(ctx context.Context, agentID ingestservice.AgentID, report ingestservice.ReadyReport) (bool, error) {
	if err := db.registryWrites.Acquire(ctx, 1); err != nil {
		return false, err
	}
	defer db.registryWrites.Release(1)

	clusterID, err := db.FindEnabledAgentCluster(ctx, agentID)
	if err != nil || clusterID == uuid.Nil() {
		return false, err
	}

	key := queries.FindFirstReadyParams{
		ClusterID: clusterID.String(),
		AgentID:   uuid.UUID(agentID).String(),
		NodeName:  report.NodeName,
		Source:    string(report.Source),
	}
	now := time.Now().UTC()
	first, err := db.queries.FindFirstReady(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		first = now.UnixMicro()
	} else if err != nil {
		return false, err
	}

	version, err := db.reserveStateVersions(ctx, 1)
	if err != nil {
		return false, err
	}

	err = db.queries.WriteReady(ctx, queries.WriteReadyParams{
		ClusterID:             key.ClusterID,
		AgentID:               key.AgentID,
		NodeName:              key.NodeName,
		Source:                key.Source,
		AgentVersion:          report.AgentVersion,
		FirstReportedUs:       first,
		ReportedUs:            now.UnixMicro(),
		ReportIntervalSeconds: report.ReportIntervalSeconds,
		Version:               version,
	})
	return err == nil, err
}
