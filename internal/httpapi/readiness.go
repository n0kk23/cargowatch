package httpapi

import (
	"context"
	"net/http"
	"time"

	"cargowatch/internal/httpx"
)

func readiness(config Config) http.HandlerFunc {
	checks := []func(context.Context) error{config.CheckRegistry, config.CheckAccounts, config.CheckBroker}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if config.CheckReady == nil || config.CheckReady(ctx) != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		for _, check := range checks {
			if check != nil && check(ctx) != nil {
				httpx.WriteError(w, http.StatusServiceUnavailable, "dependency unavailable")
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}
}
