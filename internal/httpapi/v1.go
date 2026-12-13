package httpapi

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/httpx"
)

func registerV1(router chi.Router, config Config) {
	read := router
	if config.Auth != nil {
		read = read.With(config.Auth.ProtectRead)
	}
	if config.Accounts != nil {
		router.With(config.Accounts.RequireUser).Get("/me", config.Accounts.Me)
		read = read.With(config.Accounts.RequireUser)
	} else {
		router.Get("/me", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			httpx.WriteJSON(w, http.StatusOK, map[string]bool{"authEnabled": false})
		})
	}

	events := read
	if config.Accounts != nil {
		events = events.With(requireClusterRead)
	}
	registerEventRoutes(events, config)
	registerClusterRoutes(read, config)
	registerIngestRoutes(router, config)
}
