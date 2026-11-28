package clusterregistry

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
)

func (p *Postgres) FindEnabledAgentScope(ctx context.Context, agentID uuid.UUID) (organizationID, clusterID uuid.UUID, err error) {
	row, err := p.queries.FindEnabledAgentScope(ctx, agentID)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, uuid.Nil, nil
	}
	return row.OrganizationID, row.ClusterID, err
}
