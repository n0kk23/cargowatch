package handler

import (
	"context"
	"net/http"
	"time"

	"cargowatch/internal/httpx"
)

func ListClusters(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		organizationID, ok := pathID(w, r, "organization_id")
		if !ok {
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		clusters, err := registry.ListClusters(ctx, organizationID)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
			return
		}
		httpx.WriteJSON(w, http.StatusOK, clusters)
	}
}
