package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"cargowatch/internal/audit"
	"cargowatch/internal/eventstore"
)

type EventStore interface {
	Insert(context.Context, []audit.Record) error
	List(context.Context, eventstore.Query) ([]audit.Record, error)
	Check(context.Context) error
}

type page struct {
	Items      []audit.Record `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

type AuthMiddleware interface {
	ProtectRead(http.Handler) http.Handler
	ProtectIngest(http.Handler) http.Handler
}

type Config struct {
	ClusterID string
	Auth      AuthMiddleware
}

func New(events EventStore, config Config) http.Handler {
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
	if config.Auth != nil {
		list = config.Auth.ProtectRead(list)
		ingest = config.Auth.ProtectIngest(ingest)
	}

	router.Route("/v1", func(v1 chi.Router) {
		v1.Method(http.MethodGet, "/events", list)
		v1.Method(http.MethodPost, "/ingest/kubernetes-audit", ingest)
	})

	return router
}

func listEvents(events EventStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit := 100
		if raw := params.Get("limit"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > 500 {
				writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and 500")
				return
			}
			limit = value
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
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		records, err := events.List(ctx, query)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		if records == nil {
			records = []audit.Record{}
		}

		result := page{Items: records}
		if len(records) > limit {
			result.Items = records[:limit]
			data, err := json.Marshal(eventstore.KeyOf(result.Items[limit-1]))
			if err != nil {
				writeError(w, http.StatusInternalServerError, "could not encode cursor")
				return
			}
			result.NextCursor = base64.RawURLEncoding.EncodeToString(data)
		}
		writeJSON(w, http.StatusOK, result)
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
