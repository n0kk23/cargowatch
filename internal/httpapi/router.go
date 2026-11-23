package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"cargowatch/internal/httpapi/audit"
	"cargowatch/internal/httpapi/execcorrelation"
	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/httpapi/runtime"
	"cargowatch/internal/service/auditsvc"
	"cargowatch/internal/service/execmatch"
	"cargowatch/internal/service/runtimesvc"
)

type AuthMiddleware interface {
	ProtectRead(http.Handler) http.Handler
	ProtectIngest(http.Handler) http.Handler
}

type Config struct {
	Audit       *auditsvc.Service
	Runtime     *runtimesvc.Service
	ExecMatcher *execmatch.Matcher
	CheckReady  func(context.Context) error
	Auth        AuthMiddleware
}

func New(config Config) http.Handler {
	router := chi.NewRouter()
	router.Use(middleware.GetHead)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := config.CheckReady(ctx); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	router.Route("/v1", func(v1 chi.Router) {
		readRoutes, ingestRoutes := v1, v1
		if config.Auth != nil {
			readRoutes = v1.With(config.Auth.ProtectRead)
			ingestRoutes = v1.With(config.Auth.ProtectIngest)
		}

		readRoutes.Get("/events", audithttp.List(config.Audit))
		readRoutes.Get("/runtime/events", runtimehttp.List(config.Runtime))
		ingestRoutes.Post("/ingest/kubernetes-audit", audithttp.Ingest(config.Audit))
		ingestRoutes.Post("/ingest/tetragon", runtimehttp.Ingest(config.Runtime))
		if config.ExecMatcher != nil {
			readRoutes.Get("/events/{audit_id}/runtime", execcorrelation.Find(config.ExecMatcher))
		}
	})

	return router
}
