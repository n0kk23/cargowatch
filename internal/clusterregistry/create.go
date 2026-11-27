package clusterregistry

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"cargowatch/internal/clusterregistry/queries"
)

var (
	ErrAlreadyExists        = errors.New("registry entry already exists")
	ErrOrganizationNotFound = errors.New("organization not found")
)

func (p *Postgres) CreateOrganization(ctx context.Context, id uuid.UUID) error {
	rows, err := p.queries.CreateOrganization(ctx, id)
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrAlreadyExists
	}
	return nil
}

func (p *Postgres) CreateCluster(ctx context.Context, organizationID, clusterID uuid.UUID) error {
	rows, err := p.queries.CreateCluster(ctx, queries.CreateClusterParams{ID: clusterID, OrganizationID: organizationID})
	if err != nil {
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.ConstraintName == "kubernetes_clusters_organization_id_fkey" {
			return ErrOrganizationNotFound
		}
		return err
	}
	if rows == 0 {
		return ErrAlreadyExists
	}
	return nil
}
