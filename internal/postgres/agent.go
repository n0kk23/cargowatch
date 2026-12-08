package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"

	"cargowatch/internal/postgres/queries"
)

type AgentStore struct {
	queries *queries.Queries
}

func NewAgentStore(db *sql.DB) *AgentStore {
	return &AgentStore{queries: queries.New(db)}
}

func (s *AgentStore) FindEnabledAgentCluster(ctx context.Context, agentID uuid.UUID) (uuid.UUID, error) {
	clusterID, err := s.queries.FindEnabledAgentCluster(ctx, agentID)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, nil
	}
	return clusterID, err
}
