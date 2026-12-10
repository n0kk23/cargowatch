package httpapi

import (
	"github.com/go-chi/chi/v5"

	clusterhandler "cargowatch/internal/cluster/handler"
)

func registerClusterRoutes(router chi.Router, registry clusterhandler.Registry, auth RegistryAuthMiddleware) {
	if auth != nil {
		router = router.With(auth.ProtectRegistry)
	}
	router.Get("/clusters", clusterhandler.List(registry))
	router.Post("/clusters", clusterhandler.Create(registry))
	router.Patch("/clusters/{cluster_id}", clusterhandler.Update(registry))
}
