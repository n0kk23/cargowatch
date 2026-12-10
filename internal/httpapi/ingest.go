package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/event"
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
		clusterRoutes.Post("/kubernetes-audit", withIngestCluster(check, func(cluster event.Cluster) http.HandlerFunc {
			return audithandler.Ingest(config.Audit, cluster)
		}))
		clusterRoutes.Post("/tetragon", withIngestCluster(check, func(cluster event.Cluster) http.HandlerFunc {
			return processhandler.Ingest(config.Runtime, cluster, config.Logger)
		}))
		clusterRoutes.Post("/image-observations", withIngestCluster(check, func(cluster event.Cluster) http.HandlerFunc {
			return imagehandler.Ingest(config.Images, cluster)
		}))
		clusterRoutes.Post("/deployment-changes", withIngestCluster(check, func(cluster event.Cluster) http.HandlerFunc {
			return deploymenthandler.Ingest(config.Deployments, cluster)
		}))
	})
}

func withIngestCluster(check func(context.Context, string) (bool, error), handler func(event.Cluster) http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID := chi.URLParam(r, "cluster_id")
		if check == nil {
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

		handler(event.Cluster{ClusterID: clusterID})(w, r)
	}
}
