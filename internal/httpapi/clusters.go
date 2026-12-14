package httpapi

import (
	"context"
	"net/http"
	"uuid"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	clusterhandler "cargowatch/internal/cluster/handler"
)

func registerClusterRoutes(router chi.Router, config Config) {
	var visible func(context.Context, uuid.UUID) bool
	create, remove, update, registerAgent := router, router, router, router
	if config.Accounts != nil {
		visible = func(ctx context.Context, id uuid.UUID) bool {
			return accounthandler.CurrentUser(ctx).Can(account.ReadClusters, account.Scope{ClusterID: id})
		}
		write := router.With(http.NewCrossOriginProtection().Handler)
		create = write.With(requireInstallationPermission(account.CreateClusters))
		remove = write.With(requireInstallationPermission(account.DeleteClusters))
		update = write.With(requireClusterUpdate)
		registerAgent = write.With(requireInstallationPermission(account.RegisterAgents))
	}
	router.Get("/clusters", clusterhandler.List(config.Clusters, visible, config.ReportStaleIntervals))
	create.Post("/clusters", clusterhandler.Create(config.Clusters))
	remove.Delete("/clusters/{cluster_id}", clusterhandler.Delete(config.Clusters))
	update.Patch("/clusters/{cluster_id}", clusterhandler.Update(config.Clusters))
	if config.AgentRegistrar != nil {
		registerAgent.Put("/clusters/{cluster_id}/agents/{agent_id}", clusterhandler.RegisterAgent(config.AgentRegistrar, config.AgentRegistryTimeout))
	}
}
