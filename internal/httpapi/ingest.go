package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"cargowatch/internal/audit"
)

const maxWebhookBytes = 8_388_608 // 8 MiB

func ingestAudit(events EventStore, clusterID string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, maxWebhookBytes)
		records, err := audit.ReadWebhook(data, clusterID)
		if err != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				writeError(w, http.StatusRequestEntityTooLarge, "audit payload is too large")
				return
			}
			writeError(w, http.StatusBadRequest, "invalid Kubernetes audit EventList")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := events.Insert(ctx, records); err != nil {
			writeError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}

		w.WriteHeader(http.StatusNoContent)
	}
}
