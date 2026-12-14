package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"cargowatch/internal/cluster"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres/queries"
	"cargowatch/internal/secret"
)

type AgentStore struct {
	queries *queries.Queries
}

func NewAgentStore(db *sql.DB) *AgentStore {
	return &AgentStore{queries: queries.New(db)}
}

func (s *AgentStore) RegisterAgent(ctx context.Context, agentID ingestservice.AgentID, clusterID uuid.UUID) error {
	rows, err := s.queries.RegisterAgent(ctx, queries.RegisterAgentParams{AgentID: uuid.UUID(agentID), ClusterID: clusterID})
	if failure, ok := errors.AsType[*pgconn.PgError](err); ok && failure.ConstraintName == "ingest_agents_cluster_id_fkey" {
		return cluster.ErrClusterNotFound
	}
	if err != nil {
		return fmt.Errorf("register agent: %w", secret.RedactError(err))
	}
	if rows == 0 {
		return errors.New("agent is already registered to another cluster")
	}
	return nil
}

func (s *AgentStore) FindEnabledAgentCluster(ctx context.Context, agentID ingestservice.AgentID) (uuid.UUID, error) {
	clusterID, err := s.queries.FindEnabledAgentCluster(ctx, uuid.UUID(agentID))
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil(), nil
	}
	return clusterID, err
}

func (s *AgentStore) RecordAgentReady(ctx context.Context, agentID ingestservice.AgentID, report ingestservice.ReadyReport) (bool, error) {
	var interval sql.NullInt32
	if report.ReportIntervalSeconds != nil {
		interval = sql.NullInt32{Int32: *report.ReportIntervalSeconds, Valid: true}
	}

	rows, err := s.queries.RecordAgentReady(ctx, queries.RecordAgentReadyParams{
		AgentID:               uuid.UUID(agentID),
		NodeName:              report.NodeName,
		Source:                string(report.Source),
		AgentVersion:          report.AgentVersion,
		ReportIntervalSeconds: interval,
	})
	return rows > 0, err
}
