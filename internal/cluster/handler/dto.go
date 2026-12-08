package handler

import (
	"time"

	"github.com/google/uuid"
)

type updateClusterRequest struct {
	IsEnabled *bool `json:"isEnabled"`
	Version   int64 `json:"version"`
}

type clusterResponse struct {
	ID             uuid.UUID `json:"id"`
	OrganizationID uuid.UUID `json:"organizationId"`
	IsEnabled      bool      `json:"isEnabled"`
	Version        int64     `json:"version"`
	CreatedAt      time.Time `json:"createdAt"`
	UpdatedAt      time.Time `json:"updatedAt"`
}
