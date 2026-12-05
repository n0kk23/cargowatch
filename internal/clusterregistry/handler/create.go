package handler

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/clusterregistry"
	"cargowatch/internal/httpx"
)

type Registry interface {
	CreateOrganization(context.Context) (clusterregistry.Organization, error)
	CreateCluster(context.Context, uuid.UUID) (clusterregistry.Cluster, error)
	ListClusters(context.Context, uuid.UUID) ([]clusterregistry.Cluster, error)
	SetClusterEnabled(context.Context, uuid.UUID, uuid.UUID, bool, int64) error
}

func CreateOrganization(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		organization, err := registry.CreateOrganization(ctx)
		if err != nil {
			writeCreateError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, organization)
	}
}

func CreateCluster(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		organizationID, ok := pathID(w, r, "organization_id")
		if !ok {
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		cluster, err := registry.CreateCluster(ctx, organizationID)
		if err != nil {
			writeCreateError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, cluster)
	}
}

func writeCreateError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, clusterregistry.ErrOrganizationNotFound):
		httpx.WriteError(w, http.StatusNotFound, "organization not found")
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
	}
}
