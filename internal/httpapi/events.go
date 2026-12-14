package httpapi

import (
	"context"
	"net/http"
	"uuid"

	"github.com/go-chi/chi/v5"

	accounthandler "cargowatch/internal/account/handler"
	alerthandler "cargowatch/internal/event/alert/handler"
	audithandler "cargowatch/internal/event/audit/handler"
	deploymenthandler "cargowatch/internal/event/deployment/handler"
	exechandler "cargowatch/internal/event/exec/handler"
	flowhandler "cargowatch/internal/event/flow/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	podsecurityhandler "cargowatch/internal/event/podsecurity/handler"
	processhandler "cargowatch/internal/event/process/handler"
	timelinehandler "cargowatch/internal/event/timeline/handler"
)

func registerEventRoutes(router chi.Router, config Config) {
	router.Get("/alerts", alerthandler.List(config.Alerts))
	if config.AlertStatuses != nil {
		var actor alerthandler.StatusActor
		if config.Accounts != nil {
			actor = func(ctx context.Context, clusterID uuid.UUID) (*uuid.UUID, bool) {
				user := accounthandler.CurrentUser(ctx)
				return &user.ID, user.CanManageCluster(clusterID)
			}
		}
		router.With(http.NewCrossOriginProtection().Handler).
			Patch("/alerts/{alert_id}/status", alerthandler.UpdateStatus(config.AlertStatuses, actor))
	}
	router.Get("/events", audithandler.List(config.Audit))
	router.Get("/events/{audit_id}/runtime", exechandler.Find(config.ExecMatcher))
	router.Get("/network/flows", flowhandler.List(config.Flows))
	router.Get("/runtime/events", processhandler.List(config.Runtime))
	router.Get("/images/events", imagehandler.List(config.Images))
	router.Get("/deployments/changes", deploymenthandler.List(config.Deployments))
	if config.PodSecurity != nil {
		router.Get("/pods/security", podsecurityhandler.List(config.PodSecurity))
	}
	if config.PodTimeline != nil {
		router.Get("/pods/{namespace}/{pod}/timeline", timelinehandler.List(config.PodTimeline, config.PodHistoryMaxWindow))
	}
}
