package handler

import (
	"errors"
	"net/http"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process/service"
	"cargowatch/internal/httpx"
)

func Ingest(svc *service.Service, cluster event.Cluster) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes)
		err := svc.Ingest(
			r.Context(),
			cluster,
			data,
			httpx.MaxWebhookBytes+1,
		)
		switch {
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
