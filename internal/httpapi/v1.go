package httpapi

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

func registerV1(router chi.Router, config Config) {
	read := router
	if config.Auth != nil {
		read = read.With(config.Auth.ProtectRead)
	}
	if config.Accounts != nil {
		router.Get("/me", config.Accounts.Me)
		read = read.With(func(http.Handler) http.Handler {
			return http.HandlerFunc(http.NotFound)
		})
	}

	registerEventRoutes(read, config)
	registerClusterRoutes(read, config.Clusters, config.RegistryAuth)
	registerIngestRoutes(router, config)
}
