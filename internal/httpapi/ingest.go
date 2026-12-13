package httpapi

import (
	"context"
	"net/http"
	"time"
	"uuid"

	"github.com/go-chi/chi/v5"

	audithandler "cargowatch/internal/event/audit/handler"
	deploymenthandler "cargowatch/internal/event/deployment/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	processhandler "cargowatch/internal/event/process/handler"
	"cargowatch/internal/httpx"
)

func registerIngestRoutes(router chi.Router, config Config) {
	router.Route("/ingest/{cluster_id}", func(clusterRoutes chi.Router) {
		if config.Auth != nil {
			clusterRoutes = clusterRoutes.With(config.Auth.ProtectIngest)
		}

		check := config.IsClusterEnabled
		clusterRoutes.Post("/kubernetes-audit", withIngestCluster(check, func(clusterID uuid.UUID) http.HandlerFunc {
			return audithandler.Ingest(config.Audit, clusterID, config.AuditReader)
		}))
		clusterRoutes.Post("/tetragon", withIngestCluster(check, func(clusterID uuid.UUID) http.HandlerFunc {
			return processhandler.Ingest(config.Runtime, clusterID, config.Logger)
		}))
		clusterRoutes.Post("/image-observations", withIngestCluster(check, func(clusterID uuid.UUID) http.HandlerFunc {
			return imagehandler.Ingest(config.Images, clusterID)
		}))
		clusterRoutes.Post("/deployment-changes", withIngestCluster(check, func(clusterID uuid.UUID) http.HandlerFunc {
			return deploymenthandler.Ingest(config.Deployments, clusterID)
		}))
	})
}

func withIngestCluster(check func(context.Context, uuid.UUID) (bool, error), handler func(uuid.UUID) http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rawID := chi.URLParam(r, "cluster_id")
		clusterID, err := uuid.Parse(rawID)
		if check == nil || err != nil || clusterID == uuid.Nil() || clusterID.String() != rawID {
			httpx.WriteError(w, http.StatusNotFound, "cluster not found")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		enabled, err := check(ctx, clusterID)
		cancel()
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
			return
		}
		if !enabled {
			httpx.WriteError(w, http.StatusNotFound, "cluster not found")
			return
		}

		handler(clusterID)(w, r)
	}
}
