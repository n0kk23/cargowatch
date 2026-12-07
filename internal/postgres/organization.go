package postgres

import (
	"context"
	"database/sql"

	"cargowatch/internal/organization"
	"cargowatch/internal/postgres/queries"
)

type OrganizationStore struct {
	queries *queries.Queries
}

func NewOrganizationStore(db *sql.DB) *OrganizationStore {
	return &OrganizationStore{queries: queries.New(db)}
}

func (s *OrganizationStore) CreateOrganization(ctx context.Context) (organization.Organization, error) {
	row, err := s.queries.CreateOrganization(ctx)
	return organization.Organization(row), err
}
