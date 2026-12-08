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
	ID        uuid.UUID `json:"id"`
	IsEnabled bool      `json:"isEnabled"`
	Version   int64     `json:"version"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}
