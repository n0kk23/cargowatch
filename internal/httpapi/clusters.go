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
	var visible func(context.Context, uuid.UUID) bool
	admin, update := router, router
	if config.Accounts != nil {
		visible = func(ctx context.Context, id uuid.UUID) bool {
			return accounthandler.CurrentUser(ctx).CanReadCluster(id)
		}
		write := router.With(http.NewCrossOriginProtection().Handler)
		admin = write.With(requireInstallationAdmin)
		update = write.With(requireClusterManage)
	}
	router.Get("/clusters", clusterhandler.List(config.Clusters, visible, config.ReportStaleIntervals))
	admin.Post("/clusters", clusterhandler.Create(config.Clusters))
	admin.Delete("/clusters/{cluster_id}", clusterhandler.Delete(config.Clusters))
	update.Patch("/clusters/{cluster_id}", clusterhandler.Update(config.Clusters))
	if config.AgentRegistrar != nil {
		admin.Put("/clusters/{cluster_id}/agents/{agent_id}", clusterhandler.RegisterAgent(config.AgentRegistrar, config.AgentRegistryTimeout))
	}
}
