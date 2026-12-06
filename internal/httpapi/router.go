package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	registryhandler "cargowatch/internal/clusterregistry/handler"
	"cargowatch/internal/event"
	audithandler "cargowatch/internal/event/audit/handler"
	auditservice "cargowatch/internal/event/audit/service"
	exechandler "cargowatch/internal/event/exec/handler"
	execservice "cargowatch/internal/event/exec/service"
	imagehandler "cargowatch/internal/event/image/handler"
	imageservice "cargowatch/internal/event/image/service"
	processhandler "cargowatch/internal/event/process/handler"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/httpx"
)

type AuthMiddleware interface {
	ProtectRead(http.Handler) http.Handler
	ProtectIngest(http.Handler) http.Handler
}

type RegistryAuthMiddleware interface {
	ProtectRegistry(http.Handler) http.Handler
}

type RegistryAuthStub struct{}

func (RegistryAuthStub) ProtectRegistry(next http.Handler) http.Handler {
	return next
}

type Config struct {
	Audit                   *auditservice.Service
	Runtime                 *processservice.Service
	Images                  *imageservice.Service
	ExecMatcher             *execservice.Matcher
	CheckReady              func(context.Context) error
	CheckRegistryReady      func(context.Context) error
	CheckAgentsReady        func(context.Context) error
	CheckBrokerReady        func(context.Context) error
	Auth                    AuthMiddleware
	Registry                registryhandler.Registry
	RegistryAuth            RegistryAuthMiddleware
	FindClusterOrganization func(context.Context, string) (string, error)
}

func New(config Config) http.Handler {
	router := chi.NewRouter()
	router.Use(middleware.GetHead)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.Get("/readyz", readiness(config.CheckReady, config.CheckRegistryReady, config.CheckAgentsReady, config.CheckBrokerReady))
	router.Get("/readyz/read", readiness(config.CheckReady))
	if config.CheckRegistryReady != nil {
		router.Get("/readyz/ingest", readiness(config.CheckReady, config.CheckRegistryReady))
	}
	if config.CheckBrokerReady != nil {
		router.Get("/readyz/grpc", readiness(config.CheckRegistryReady, config.CheckAgentsReady, config.CheckBrokerReady))
	}

	router.Route("/v1", func(v1 chi.Router) {
		readRoutes, ingestRoutes := v1.With(requireOrganization), v1
		if config.Auth != nil {
			readRoutes = readRoutes.With(config.Auth.ProtectRead)
			ingestRoutes = v1.With(config.Auth.ProtectIngest)
		}

		readRoutes.Get("/organizations/{organization_id}/events", audithandler.List(config.Audit))
		readRoutes.Get("/organizations/{organization_id}/runtime/events", processhandler.List(config.Runtime))
		if config.Images != nil {
			readRoutes.Get("/organizations/{organization_id}/images/events", imagehandler.List(config.Images))
		}
		if config.ExecMatcher != nil {
			readRoutes.Get("/organizations/{organization_id}/events/{audit_id}/runtime", exechandler.Find(config.ExecMatcher))
		}
		if config.Registry != nil && config.RegistryAuth != nil {
			operator := v1.With(config.RegistryAuth.ProtectRegistry)
			operator.Post("/organizations", registryhandler.CreateOrganization(config.Registry))
			operator.Post("/organizations/{organization_id}/clusters", registryhandler.CreateCluster(config.Registry))
			operator.Get("/organizations/{organization_id}/clusters", registryhandler.ListClusters(config.Registry))
			operator.Patch("/organizations/{organization_id}/clusters/{cluster_id}", registryhandler.UpdateCluster(config.Registry))
		}
		if config.FindClusterOrganization != nil {
			ingestRoutes.Post("/ingest/{cluster_id}/kubernetes-audit", ingest(config.FindClusterOrganization, func(cluster event.Cluster) http.HandlerFunc {
				return audithandler.Ingest(config.Audit, cluster)
			}))
			ingestRoutes.Post("/ingest/{cluster_id}/tetragon", ingest(config.FindClusterOrganization, func(cluster event.Cluster) http.HandlerFunc {
				return processhandler.Ingest(config.Runtime, cluster)
			}))
			if config.Images != nil {
				ingestRoutes.Post("/ingest/{cluster_id}/image-observations", ingest(config.FindClusterOrganization, func(cluster event.Cluster) http.HandlerFunc {
					return imagehandler.Ingest(config.Images, cluster)
				}))
			}
		}
	})

	return router
}

func readiness(checks ...func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		for _, check := range checks {
			if check != nil && check(ctx) != nil {
				httpx.WriteError(w, http.StatusServiceUnavailable, "dependency unavailable")
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}
}

func ingest(check func(context.Context, string) (string, error), handler func(event.Cluster) http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID := chi.URLParam(r, "cluster_id")
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		organizationID, err := check(ctx, clusterID)
		cancel()
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
			return
		}
		if organizationID == "" {
			httpx.WriteError(w, http.StatusNotFound, "cluster not found")
			return
		}

		handler(event.Cluster{OrganizationID: organizationID, ClusterID: clusterID})(w, r)
	}
}

func requireOrganization(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := chi.URLParam(r, "organization_id")
		id, err := uuid.Parse(raw)
		if err != nil || id == uuid.Nil || id.String() != raw {
			httpx.WriteError(w, http.StatusBadRequest, "invalid organization ID")
			return
		}

		next.ServeHTTP(w, r)
	})
}
