package httpapi

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/httpx"
)

func registerV1(router chi.Router, config Config) {
	read := router
	if config.Accounts != nil {
		router.With(config.Accounts.RequireUser).Get("/me", config.Accounts.Me)
		read = read.With(config.Accounts.RequireUser)
	} else {
		router.Get("/me", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			httpx.WriteJSON(w, http.StatusOK, map[string]bool{"authEnabled": false})
		})
	}

	registerEventRoutes(read, config)
	registerClusterRoutes(read, config)
	if !config.HTTPImportToken.IsEmpty() {
		registerIngestRoutes(router, config)
	}
}
