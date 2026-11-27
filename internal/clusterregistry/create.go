package clusterregistry

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

var ErrOrganizationNotFound = errors.New("organization not found")

func (p *Postgres) CreateOrganization(ctx context.Context) (Organization, error) {
	row, err := p.queries.CreateOrganization(ctx)
	return Organization(row), err
}

func (p *Postgres) CreateCluster(ctx context.Context, organizationID uuid.UUID) (Cluster, error) {
	row, err := p.queries.CreateCluster(ctx, organizationID)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.ConstraintName == "kubernetes_clusters_organization_id_fkey" {
		return Cluster{}, ErrOrganizationNotFound
	}
	return Cluster(row), err
}
