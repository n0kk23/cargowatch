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

func (s *AgentStore) FindEnabledAgentScope(ctx context.Context, agentID uuid.UUID) (organizationID, clusterID uuid.UUID, err error) {
	row, err := s.queries.FindEnabledAgentScope(ctx, agentID)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, uuid.Nil, nil
	}
	return row.OrganizationID, row.ClusterID, err
}
