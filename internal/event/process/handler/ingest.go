package handler

import (
	"errors"
	"net/http"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process/service"
	"cargowatch/internal/httpx"
)

func Ingest(svc *service.Service, cluster event.Cluster, logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes)
		result, err := svc.Ingest(r.Context(), cluster, data, httpx.MaxWebhookBytes+1)
		if err == nil && len(result.Rejected) > 0 && logger != nil {
			logger.Warn(
				"Tetragon batch contained rejected records",
				zap.String("clusterId", cluster.ClusterID),
				zap.Int("accepted", result.Accepted),
				zap.Int("filtered", result.Filtered),
				zap.Int("rejected", len(result.Rejected)),
			)
		}
		switch {
		case err == nil && len(result.Rejected) > 0 && result.Accepted == 0:
			httpx.WriteJSON(w, http.StatusBadRequest, result)
		case err == nil && len(result.Rejected) > 0:
			httpx.WriteJSON(w, http.StatusOK, result)
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, event.ErrInvalidPayload):
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "runtime payload is too large")
				return
			}
			httpx.WriteError(w, http.StatusBadRequest, "invalid Tetragon event batch")
		default:
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
		}
	}
}
