package httpapi

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
	"time"
	"uuid"

	"github.com/go-chi/chi/v5"

	clusterservice "cargowatch/internal/cluster/service"
	audithandler "cargowatch/internal/event/audit/handler"
	deploymenthandler "cargowatch/internal/event/deployment/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	processhandler "cargowatch/internal/event/process/handler"
	"cargowatch/internal/httpx"
	"cargowatch/internal/secret"
)

func registerIngestRoutes(router chi.Router, config Config) {
	router.Route("/ingest/{cluster_id}", func(clusterRoutes chi.Router) {
		clusterRoutes.Use(requireImportToken(config.HTTPImportToken))

		check := config.IsClusterEnabled
		timeout := cmp.Or(config.ImportLookupTimeout, clusterservice.DefaultTimeout)
		clusterRoutes.Post("/kubernetes-audit", withIngestCluster(check, timeout, func(clusterID uuid.UUID) http.HandlerFunc {
			return audithandler.Ingest(config.Audit, clusterID, config.AuditReader)
		}))
		clusterRoutes.Post("/tetragon", withIngestCluster(check, timeout, func(clusterID uuid.UUID) http.HandlerFunc {
			return processhandler.Ingest(config.Runtime, clusterID, config.Logger)
		}))
		clusterRoutes.Post("/image-observations", withIngestCluster(check, timeout, func(clusterID uuid.UUID) http.HandlerFunc {
			return imagehandler.Ingest(config.Images, clusterID)
		}))
		clusterRoutes.Post("/deployment-changes", withIngestCluster(check, timeout, func(clusterID uuid.UUID) http.HandlerFunc {
			return deploymenthandler.Ingest(config.Deployments, clusterID)
		}))
	})
}

func withIngestCluster(check func(context.Context, uuid.UUID) (bool, error), timeout time.Duration, handler func(uuid.UUID) http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rawID := r.PathValue("cluster_id")
		clusterID, ok := httpx.ParseClusterID(rawID)
		if check == nil || !ok {
			httpx.WriteError(w, http.StatusNotFound, "cluster not found")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), timeout)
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

func requireImportToken(token secret.Secret) func(http.Handler) http.Handler {
	expected := sha256.Sum256([]byte(token.Reveal()))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			headers := r.Header.Values("Authorization")
			if len(headers) == 1 {
				scheme, credential, ok := strings.Cut(headers[0], " ")
				if ok && strings.EqualFold(scheme, "Bearer") {
					actual := sha256.Sum256([]byte(credential))
					if subtle.ConstantTimeCompare(actual[:], expected[:]) == 1 {
						next.ServeHTTP(w, r)
						return
					}
				}
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			httpx.WriteError(w, http.StatusUnauthorized, "import token required")
		})
	}
}
