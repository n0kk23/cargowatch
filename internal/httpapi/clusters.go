package httpapi

import (
	"context"
	"net/http"
	"uuid"

	"github.com/go-chi/chi/v5"

	accounthandler "cargowatch/internal/account/handler"
	clusterhandler "cargowatch/internal/cluster/handler"
)

func registerClusterRoutes(router chi.Router, config Config) {
	if config.RegistryAuth != nil {
		router = router.With(config.RegistryAuth.ProtectRegistry)
	}
	var visible func(context.Context, uuid.UUID) bool
	create, update := router, router
	if config.Accounts != nil {
		visible = func(ctx context.Context, id uuid.UUID) bool {
			return accounthandler.CurrentUser(ctx).CanReadCluster(id)
		}
		write := router.With(http.NewCrossOriginProtection().Handler)
		create = write.With(requireClusterCreate)
		update = write.With(requireClusterManage)
	}
	router.Get("/clusters", clusterhandler.List(config.Clusters, visible))
	create.Post("/clusters", clusterhandler.Create(config.Clusters))
	update.Patch("/clusters/{cluster_id}", clusterhandler.Update(config.Clusters))
}
