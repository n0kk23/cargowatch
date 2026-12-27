package handler

import (
	"context"
	"net/http"

	"cargowatch/internal/httpx"
)

type DetectionMode interface {
	DetectionEnabled(context.Context) (bool, error)
	SetDetectionMode(context.Context, bool) error
}

func GetDetectionMode(mode DetectionMode) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		enabled, err := mode.DetectionEnabled(r.Context())
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "detection mode unavailable")
			return
		}
		httpx.WriteJSON(w, http.StatusOK, detectionModeResponse{Enabled: enabled})
	}
}

func SetDetectionMode(mode DetectionMode) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body enabledRequest
		if !decodeSettingsRequest(w, r, &body) || body.Enabled == nil {
			httpx.WriteError(w, http.StatusBadRequest, "enabled is required")
			return
		}
		if err := mode.SetDetectionMode(r.Context(), *body.Enabled); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "detection mode unavailable")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func RequireDetectionEnabled(mode DetectionMode) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			enabled, err := mode.DetectionEnabled(r.Context())
			if err != nil {
				httpx.WriteError(w, http.StatusServiceUnavailable, "detection mode unavailable")
				return
			}
			if !enabled {
				httpx.WriteError(w, http.StatusNotFound, "detection is disabled")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
