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

//go:embed sql/10_cluster_registry/rebind.sql
var rebindAgentSQL string

func (db *ClickHouse) RegisterAgent(ctx context.Context, agentID ingestservice.AgentID, clusterID uuid.UUID) error {
	if _, err := db.findCluster(ctx, clusterID); err != nil {
		return err
	}

	agent := uuid.UUID(agentID).String()
	for ctx.Err() == nil {
		err := db.bindAgent(ctx, agent, clusterID)
		if !keeperConflict(err) {
			return err
		}
	}
	return ctx.Err()
}

func (db *ClickHouse) bindAgent(ctx context.Context, agent string, clusterID uuid.UUID) error {
	current, err := db.queries.FindAgentCluster(ctx, queries.FindAgentClusterParams{AgentID: agent})
	if errors.Is(err, sql.ErrNoRows) {
		return db.queries.WriteAgent(ctx, queries.WriteAgentParams{
			AgentID:   agent,
			ClusterID: clusterID.String(),
			IsEnabled: true,
			Version:   1,
		})
	}
	if err != nil {
		return err
	}

	currentID, err := uuid.Parse(current.ClusterID)
	if err != nil || currentID == clusterID {
		return err
	}
	if _, err := db.findCluster(ctx, currentID); !errors.Is(err, cluster.ErrClusterNotFound) {
		if err != nil {
			return err
		}
		return ingestservice.ErrAgentAlreadyBound
	}

	// Agent registrations survive a cluster tombstone and can be rebound once
	// that cluster is deleted. CAS prevents two replacements claiming one agent.
	_, err = db.conn.ExecContext(ctx, rebindAgentSQL,
		clickhouse.Named("agent_id", agent),
		clickhouse.Named("cluster_id", clusterID.String()),
		clickhouse.Named("expected_version", current.Version),
	)
	return err
}

func (db *ClickHouse) FindEnabledAgentCluster(ctx context.Context, agentID ingestservice.AgentID) (uuid.UUID, error) {
	row, err := db.queries.FindAgentCluster(ctx, queries.FindAgentClusterParams{AgentID: uuid.UUID(agentID).String()})
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil(), nil
	}
	if err != nil || !row.IsEnabled {
		return uuid.Nil(), err
	}

	id, err := uuid.Parse(row.ClusterID)
	if err != nil {
		return uuid.Nil(), err
	}
	enabled, err := db.IsClusterEnabled(ctx, id)
	if err != nil || !enabled {
		return uuid.Nil(), err
	}
	return id, nil
}

func (db *ClickHouse) RecordAgentReady(ctx context.Context, agentID ingestservice.AgentID, report ingestservice.ReadyReport) (bool, error) {
	clusterID, err := db.FindEnabledAgentCluster(ctx, agentID)
	if err != nil || clusterID == uuid.Nil() {
		return false, err
	}

	// ClickHouse merges the earliest report time and the latest report tuple
	// independently so concurrent or delayed writes cannot regress either.
	params := queries.WriteReadyParams{
		ClusterID:             clusterID.String(),
		AgentID:               agentID.String(),
		NodeName:              report.NodeName,
		Source:                string(report.Source),
		AgentVersion:          report.AgentVersion,
		ReportedUs:            time.Now().UnixMicro(),
		ReportIntervalSeconds: report.ReportIntervalSeconds,
	}
	if snapshot := report.Diagnostics; snapshot != nil {
		params.HasDiagnostics = true
		params.QueueBytes = snapshot.QueueBytes
		params.QueueBatches = snapshot.QueueBatches
		params.UnacknowledgedSeconds = snapshot.UnacknowledgedSeconds
		params.DiscardedRecords = snapshot.DiscardedRecords
	}
	err = db.queries.WriteReady(ctx, params)
	return err == nil, err
}
