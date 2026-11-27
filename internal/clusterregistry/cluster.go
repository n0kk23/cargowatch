package clusterregistry

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/clusterregistry/queries"
)

var (
	ErrClusterNotFound = errors.New("cluster not found")
	ErrVersionConflict = errors.New("cluster version conflict")
)

type Cluster struct {
	ID             uuid.UUID `json:"id"`
	OrganizationID uuid.UUID `json:"organizationId"`
	IsEnabled      bool      `json:"isEnabled"`
	Version        int64     `json:"version"`
	CreatedAt      time.Time `json:"createdAt"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

func (p *Postgres) ListClusters(ctx context.Context, organizationID uuid.UUID) ([]Cluster, error) {
	rows, err := p.queries.ListClusters(ctx, organizationID)
	if err != nil {
		return nil, err
	}

	clusters := make([]Cluster, len(rows))
	for i, row := range rows {
		clusters[i] = Cluster(row)
	}
	return clusters, nil
}

func (p *Postgres) SetClusterEnabled(ctx context.Context, organizationID, clusterID uuid.UUID, isEnabled bool, expectedVersion int64) error {
	result, err := p.queries.SetClusterEnabled(ctx, queries.SetClusterEnabledParams{
		IsEnabled:       isEnabled,
		OrganizationID:  organizationID,
		ID:              clusterID,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	if result.Applied {
		return nil
	}
	if result.Found {
		return ErrVersionConflict
	}
	return ErrClusterNotFound
}
