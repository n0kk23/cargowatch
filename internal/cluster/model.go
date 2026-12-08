package cluster

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrOrganizationNotFound = errors.New("organization not found")
	ErrClusterNotFound      = errors.New("cluster not found")
	ErrVersionConflict      = errors.New("cluster version conflict")
	ErrInvalidVersion       = errors.New("cluster version must be positive")
)

type Cluster struct {
	ID             uuid.UUID
	OrganizationID uuid.UUID
	IsEnabled      bool
	Version        int64
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
