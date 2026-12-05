package handler

import (
	"context"
	"errors"
	"net/http"
	"time"

	"cargowatch/internal/clusterregistry"
	"cargowatch/internal/httpx"
)

type updateClusterRequest struct {
	IsEnabled *bool `json:"isEnabled"`
	Version   int64 `json:"version"`
}

func UpdateCluster(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		organizationID, ok := pathID(w, r, "organization_id")
		if !ok {
			return
		}
		clusterID, ok := pathID(w, r, "cluster_id")
		if !ok {
			return
		}

		var req updateClusterRequest
		const invalidRequest = "expected a JSON object with an isEnabled boolean and a positive version"
		if !decodeRequest(w, r, &req, invalidRequest) {
			return
		}
		if req.IsEnabled == nil || req.Version < 1 {
			httpx.WriteError(w, http.StatusBadRequest, invalidRequest)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		err := registry.SetClusterEnabled(ctx, organizationID, clusterID, *req.IsEnabled, req.Version)
		switch {
		case errors.Is(err, clusterregistry.ErrClusterNotFound):
			httpx.WriteError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, clusterregistry.ErrVersionConflict):
			httpx.WriteError(w, http.StatusConflict, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}
