package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"cargowatch/internal/eventstore"
	"cargowatch/internal/runtimeevent"
)

type RuntimeStore interface {
	InsertRuntime(context.Context, []runtimeevent.ProcessEvent) error
	ListRuntime(context.Context, eventstore.RuntimeQuery) ([]runtimeevent.ProcessEvent, error)
}

func ingestRuntime(store RuntimeStore, clusterID string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, maxWebhookBytes)
		records, err := runtimeevent.ReadTetragon(data, clusterID, maxWebhookBytes+1)
		if err != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				writeError(w, http.StatusRequestEntityTooLarge, "runtime payload is too large")
				return
			}
			writeError(w, http.StatusBadRequest, "invalid Tetragon event batch")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := store.InsertRuntime(ctx, records); err != nil {
			writeError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func listRuntimeEvents(store RuntimeStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit, ok := pageLimit(w, params.Get("limit"))
		if !ok {
			return
		}

		var after *eventstore.RuntimeKey
		if raw := params.Get("cursor"); raw != "" {
			data, err := base64.RawURLEncoding.DecodeString(raw)
			var key eventstore.RuntimeKey
			if err != nil || json.Unmarshal(data, &key) != nil || key.ClusterID == "" ||
				key.Node == "" || key.ExecID == "" || key.Type == "" {
				writeError(w, http.StatusBadRequest, "invalid cursor")
				return
			}
			after = &key
		}

		query := eventstore.RuntimeQuery{
			ClusterID: params.Get("cluster_id"),
			Namespace: params.Get("namespace"),
			Pod:       params.Get("pod"),
			Container: params.Get("container"),
			Type:      params.Get("type"),
			ExecID:    params.Get("exec_id"),
			After:     after,
			Limit:     limit + 1,
		}
		writeEventPage(w, r.Context(), limit, func(ctx context.Context) ([]runtimeevent.ProcessEvent, error) {
			return store.ListRuntime(ctx, query)
		}, eventstore.RuntimeKeyOf)
	}
}
