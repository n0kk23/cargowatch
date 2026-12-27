package httpapi

import (
	"context"
	"net/http"
	"uuid"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/account"

	alerthandler "cargowatch/internal/event/alert/handler"
	audithandler "cargowatch/internal/event/audit/handler"
	deploymenthandler "cargowatch/internal/event/deployment/handler"
	exechandler "cargowatch/internal/event/exec/handler"
	flowhandler "cargowatch/internal/event/flow/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	incidenthandler "cargowatch/internal/event/incident/handler"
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
	actor := func(ctx context.Context) *uuid.UUID {
		if !authorize {
			return nil
		}
		user := account.CurrentUser(ctx)
		return &user.ID
	}
	if config.AlertStatuses != nil {
		router.With(requireEventScope(authorize, account.UpdateAlerts), http.NewCrossOriginProtection().Handler).
			Patch("/alerts/{alert_id}/status", alerthandler.UpdateStatus(config.AlertStatuses, actor))
	}
	if config.Incidents != nil {
		read.Get("/incidents", incidenthandler.List(config.Incidents))
		read.Get("/incidents/{incident_id}", incidenthandler.Get(config.Incidents))
		// Editing reveals evidence membership, so management alone cannot grant access.
		mutate := read.With(requireEventScope(authorize, account.ManageIncidents), http.NewCrossOriginProtection().Handler)
		mutate.Post("/incidents", incidenthandler.Create(config.Incidents, actor))
		mutate.Patch("/incidents/{incident_id}", incidenthandler.Update(config.Incidents, actor))
	}
	registerDetectionMode(router, config)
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

func registerDetectionMode(router chi.Router, config Config) {
	if config.DetectionMode == nil {
		return
	}

	admin := router
	if config.Accounts != nil {
		admin = admin.With(requireInstallationPermission(account.ManageAccess))
	}
	admin.Get("/detection-mode", alerthandler.GetDetectionMode(config.DetectionMode))
	admin.With(http.NewCrossOriginProtection().Handler).Put("/detection-mode", alerthandler.SetDetectionMode(config.DetectionMode))
}

func registerAlertSettings(router chi.Router, config Config) {
	if config.AlertSettings == nil {
		return
	}

	scoped := router.With(requireEventScope(config.Accounts != nil, account.ManageAlerts))
	if config.DetectionMode != nil {
		scoped = scoped.With(alerthandler.RequireDetectionEnabled(config.DetectionMode))
	}
	mutate := scoped.With(http.NewCrossOriginProtection().Handler)
	scoped.Get("/detection-rules", alerthandler.ListRules(config.AlertSettings))
	mutate.Put("/detection-rules/{rule_id}", alerthandler.SetRule(config.AlertSettings))
	scoped.Get("/alert-channels", alerthandler.ListAlertChannels(config.AlertSettings))
	scoped.Get("/alert-routes", alerthandler.ListAlertRoutes(config.AlertSettings))
	mutate.Post("/alert-routes", alerthandler.CreateAlertRoute(config.AlertSettings))
	mutate.Delete("/alert-routes/{route_id}", alerthandler.DeleteAlertRoute(config.AlertSettings))
}
