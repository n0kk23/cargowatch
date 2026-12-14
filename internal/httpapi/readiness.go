package httpapi

import (
	"cmp"
	"context"
	"net/http"
	"time"

	"cargowatch/internal/httpx"
)

const defaultReadyTimeout = 2 * time.Second

func readiness(config Config) http.HandlerFunc {
	timeout := cmp.Or(config.ReadyTimeout, defaultReadyTimeout)
	checks := []struct {
		run     func(context.Context) error
		message string
	}{
		{run: config.CheckRegistry, message: "cluster registry unavailable"},
		{run: config.CheckAccounts, message: "account store unavailable"},
		{run: config.CheckBroker, message: "broker unavailable"},
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()

		if config.CheckReady == nil || config.CheckReady(ctx) != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		for _, check := range checks {
			if check.run != nil && check.run(ctx) != nil {
				httpx.WriteError(w, http.StatusServiceUnavailable, check.message)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}
}
