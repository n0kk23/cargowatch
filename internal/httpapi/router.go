package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"go.uber.org/zap"

	accounthandler "cargowatch/internal/account/handler"
	clusterhandler "cargowatch/internal/cluster/handler"
	"cargowatch/internal/event"
	audithandler "cargowatch/internal/event/audit/handler"
	exechandler "cargowatch/internal/event/exec/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	processhandler "cargowatch/internal/event/process/handler"
	"cargowatch/internal/httpx"
	organizationhandler "cargowatch/internal/organization/handler"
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
	Logger                  *zap.Logger
	Audit                   audithandler.Service
	Runtime                 processhandler.Service
	Images                  imagehandler.Service
	ExecMatcher             exechandler.Matcher
	CheckReady              func(context.Context) error
	CheckRegistry           func(context.Context) error
	CheckAccounts           func(context.Context) error
	CheckBroker             func(context.Context) error
	Auth                    AuthMiddleware
	Accounts                *accounthandler.Handler
	Organizations           organizationhandler.Creator
	Clusters                clusterhandler.Registry
	RegistryAuth            RegistryAuthMiddleware
	FindClusterOrganization func(context.Context, string) (string, error)
}

func New(config Config) http.Handler {
	router := chi.NewRouter()
	router.Use(middleware.GetHead)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.Get("/readyz", readiness(config))

	if config.Accounts != nil {
		router.Get("/auth/register", config.Accounts.Register)
		router.Get("/auth/login", config.Accounts.Login)
		router.Get(accounthandler.CallbackPath, config.Accounts.Callback)
		router.With(http.NewCrossOriginProtection().Handler).Post("/auth/logout", config.Accounts.Logout)
	}

	router.Route("/v1", func(v1 chi.Router) {
		readRoutes, ingestRoutes := v1.With(requireOrganization), v1
		if config.Auth != nil {
			readRoutes = readRoutes.With(config.Auth.ProtectRead)
			ingestRoutes = v1.With(config.Auth.ProtectIngest)
		}

		if config.Accounts != nil {
			v1.Get("/me", config.Accounts.Me)
		} else {
			readRoutes.Get("/organizations/{organization_id}/events", audithandler.List(config.Audit))
			readRoutes.Get("/organizations/{organization_id}/runtime/events", processhandler.List(config.Runtime))
			if config.Images != nil {
				readRoutes.Get("/organizations/{organization_id}/images/events", imagehandler.List(config.Images))
			}
			if config.ExecMatcher != nil {
				readRoutes.Get("/organizations/{organization_id}/events/{audit_id}/runtime", exechandler.Find(config.ExecMatcher))
			}
			if config.RegistryAuth != nil {
				operator := v1.With(config.RegistryAuth.ProtectRegistry)
				if config.Organizations != nil {
					operator.Post("/organizations", organizationhandler.Create(config.Organizations))
				}
				if config.Clusters != nil {
					operator.Post("/organizations/{organization_id}/clusters", clusterhandler.Create(config.Clusters))
					operator.Get("/organizations/{organization_id}/clusters", clusterhandler.List(config.Clusters))
					operator.Patch("/organizations/{organization_id}/clusters/{cluster_id}", clusterhandler.Update(config.Clusters))
				}
			}
		}
		if config.FindClusterOrganization != nil {
			ingestRoutes.Post("/ingest/{cluster_id}/kubernetes-audit", ingest(config.FindClusterOrganization, func(cluster event.Cluster) http.HandlerFunc {
				return audithandler.Ingest(config.Audit, cluster)
			}))
			ingestRoutes.Post("/ingest/{cluster_id}/tetragon", ingest(config.FindClusterOrganization, func(cluster event.Cluster) http.HandlerFunc {
				return processhandler.Ingest(config.Runtime, cluster, config.Logger)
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
