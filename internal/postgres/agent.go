package postgres

import (
	"context"
	"database/sql"
	"errors"
	"uuid"

	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres/queries"
)

type AgentStore struct {
	queries *queries.Queries
}

func NewAgentStore(db *sql.DB) *AgentStore {
	return &AgentStore{queries: queries.New(db)}
}

func (s *AgentStore) FindEnabledAgentCluster(ctx context.Context, agentID ingestservice.AgentID) (uuid.UUID, error) {
	clusterID, err := s.queries.FindEnabledAgentCluster(ctx, uuid.UUID(agentID))
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil(), nil
	}
	return clusterID, err
}
