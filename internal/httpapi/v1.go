package httpapi

import "github.com/go-chi/chi/v5"

func registerV1(router chi.Router, config Config) {
	read := router
	if config.Auth != nil {
		read = read.With(config.Auth.ProtectRead)
	}
	if config.Accounts != nil {
		router.With(config.Accounts.RequireUser).Get("/me", config.Accounts.Me)
		read = read.With(config.Accounts.RequireUser)
	}

	events := read
	if config.Accounts != nil {
		events = events.With(requireClusterRead)
	}
	registerEventRoutes(events, config)
	registerClusterRoutes(read, config)
	registerIngestRoutes(router, config)
}
