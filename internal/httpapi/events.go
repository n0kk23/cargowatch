package httpapi

import (
	"context"
	"net/http"
	"uuid"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/account"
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
	authorize := config.Accounts != nil
	read := router.With(requireEventScope(authorize, account.ReadEvents))
	if config.Alerts != nil {
		read.Get("/alerts", alerthandler.List(config.Alerts))
	}
	if config.AlertStatuses != nil {
		var actor alerthandler.StatusActor
		if config.Accounts != nil {
			actor = func(ctx context.Context) *uuid.UUID {
				user := accounthandler.CurrentUser(ctx)
				return &user.ID
			}
		}
		router.With(requireEventScope(authorize, account.UpdateAlerts), http.NewCrossOriginProtection().Handler).
			Patch("/alerts/{alert_id}/status", alerthandler.UpdateStatus(config.AlertStatuses, actor))
	}
	registerAlertSettings(router, config)
	read.Get("/events", audithandler.List(config.Audit))
	read.Get("/events/{audit_id}/runtime", exechandler.Find(config.ExecMatcher))
	read.Get("/network/flows", flowhandler.List(config.Flows))
	read.Get("/runtime/events", processhandler.List(config.Runtime))
	read.Get("/images/events", imagehandler.List(config.Images))
	read.Get("/deployments/changes", deploymenthandler.List(config.Deployments))
	if config.PodSecurity != nil {
		read.Get("/pods/security", podsecurityhandler.List(config.PodSecurity))
	}
	if config.PodTimeline != nil {
		read.Get("/pods/{namespace}/{pod}/timeline", timelinehandler.List(config.PodTimeline, config.PodHistoryMaxWindow))
	}
}

func registerAlertSettings(router chi.Router, config Config) {
	if config.AlertSettings == nil {
		return
	}

	scoped := router.With(requireEventScope(config.Accounts != nil, account.ManageAlerts))
	mutate := scoped.With(http.NewCrossOriginProtection().Handler)
	scoped.Get("/detection-rules", alerthandler.ListRules(config.AlertSettings))
	mutate.Put("/detection-rules/{rule_id}", alerthandler.SetRule(config.AlertSettings))
	scoped.Get("/alert-channels", alerthandler.ListAlertChannels(config.AlertSettings))
	scoped.Get("/alert-routes", alerthandler.ListAlertRoutes(config.AlertSettings))
	mutate.Post("/alert-routes", alerthandler.CreateAlertRoute(config.AlertSettings))
	mutate.Delete("/alert-routes/{route_id}", alerthandler.DeleteAlertRoute(config.AlertSettings))
}
