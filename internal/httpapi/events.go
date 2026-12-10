package httpapi

import (
	"github.com/go-chi/chi/v5"

	audithandler "cargowatch/internal/event/audit/handler"
	deploymenthandler "cargowatch/internal/event/deployment/handler"
	exechandler "cargowatch/internal/event/exec/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	processhandler "cargowatch/internal/event/process/handler"
)

func registerEventRoutes(router chi.Router, config Config) {
	router.Get("/events", audithandler.List(config.Audit))
	router.Get("/events/{audit_id}/runtime", exechandler.Find(config.ExecMatcher))
	router.Get("/runtime/events", processhandler.List(config.Runtime))
	router.Get("/images/events", imagehandler.List(config.Images))
	router.Get("/deployments/changes", deploymenthandler.List(config.Deployments))
}
