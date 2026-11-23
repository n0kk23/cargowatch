package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"cargowatch/internal/audit"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/execmatch"
)

type EventStore interface {
	Insert(context.Context, []audit.AccessEvent) error
	List(context.Context, eventstore.Query) ([]audit.AccessEvent, error)
	Check(context.Context) error
}

type AuthMiddleware interface {
	ProtectRead(http.Handler) http.Handler
	ProtectIngest(http.Handler) http.Handler
}

type Config struct {
	ClusterID   string
	Auth        AuthMiddleware
	ExecMatcher *execmatch.Matcher
}

func New(events EventStore, runtime RuntimeStore, config Config) http.Handler {
	router := chi.NewRouter()
	router.Use(middleware.GetHead)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := events.Check(ctx); err != nil {
			writeError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	var list http.Handler = listEvents(events)
	var ingest http.Handler = ingestAudit(events, config.ClusterID)
	var runtimeList http.Handler = listRuntimeEvents(runtime)
	var runtimeIngest http.Handler = ingestRuntime(runtime, config.ClusterID)
	if config.Auth != nil {
		list = config.Auth.ProtectRead(list)
		ingest = config.Auth.ProtectIngest(ingest)
		runtimeList = config.Auth.ProtectRead(runtimeList)
		runtimeIngest = config.Auth.ProtectIngest(runtimeIngest)
	}

	router.Route("/v1", func(v1 chi.Router) {
		v1.Method(http.MethodGet, "/events", list)
		v1.Method(http.MethodPost, "/ingest/kubernetes-audit", ingest)
		v1.Method(http.MethodGet, "/runtime/events", runtimeList)
		v1.Method(http.MethodPost, "/ingest/tetragon", runtimeIngest)
		if config.ExecMatcher != nil {
			var correlate http.Handler = matchExec(config.ExecMatcher)
			if config.Auth != nil {
				correlate = config.Auth.ProtectRead(correlate)
			}
			v1.Method(http.MethodGet, "/events/{audit_id}/runtime", correlate)
		}
	})

	return router
}

func listEvents(events EventStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit, ok := pageLimit(w, params.Get("limit"))
		if !ok {
			return
		}

		var after *eventstore.Key
		if raw := params.Get("cursor"); raw != "" {
			data, err := base64.RawURLEncoding.DecodeString(raw)
			var key eventstore.Key
			if err != nil || json.Unmarshal(data, &key) != nil || key.ClusterID == "" || key.AuditID == "" || key.Stage == "" {
				writeError(w, http.StatusBadRequest, "invalid cursor")
				return
			}
			after = &key
		}

		query := eventstore.Query{
			ClusterID: params.Get("cluster_id"),
			Actor:     params.Get("actor"),
			Namespace: params.Get("namespace"),
			Outcome:   params.Get("outcome"),
			Verb:      params.Get("verb"),
			After:     after,
			Limit:     limit + 1,
		}
		writeEventPage(w, r.Context(), limit, func(ctx context.Context) ([]audit.AccessEvent, error) {
			return events.List(ctx, query)
		}, eventstore.KeyOf)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
