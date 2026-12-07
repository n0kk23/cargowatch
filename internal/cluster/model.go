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
)

type Cluster struct {
	ID             uuid.UUID `json:"id"`
	OrganizationID uuid.UUID `json:"organizationId"`
	IsEnabled      bool      `json:"isEnabled"`
	Version        int64     `json:"version"`
	CreatedAt      time.Time `json:"createdAt"`
	UpdatedAt      time.Time `json:"updatedAt"`
}
