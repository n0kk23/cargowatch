package runtimehttp

import (
	"errors"
	"net/http"

	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/service"
	"cargowatch/internal/service/runtimesvc"
)

func Ingest(svc *runtimesvc.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes)
		err := svc.Ingest(r.Context(), data, httpx.MaxWebhookBytes+1)
		switch {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, service.ErrInvalidPayload):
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
