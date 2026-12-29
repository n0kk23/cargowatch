package httpapi

import (
	"context"
	"net/http"
	"time"
	"uuid"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"

	accounthandler "cargowatch/internal/account/handler"
	clusterhandler "cargowatch/internal/cluster/handler"
	alerthandler "cargowatch/internal/event/alert/handler"
	audithandler "cargowatch/internal/event/audit/handler"
	auditkubernetes "cargowatch/internal/event/audit/kubernetes"
	deploymenthandler "cargowatch/internal/event/deployment/handler"
	exechandler "cargowatch/internal/event/exec/handler"
	flowhandler "cargowatch/internal/event/flow/handler"
	imagehandler "cargowatch/internal/event/image/handler"
	incidenthandler "cargowatch/internal/event/incident/handler"
	operatorhandler "cargowatch/internal/event/operator/handler"
	podsecurityhandler "cargowatch/internal/event/podsecurity/handler"
	processhandler "cargowatch/internal/event/process/handler"
	timelinehandler "cargowatch/internal/event/timeline/handler"
	"cargowatch/internal/secret"
)

type Config struct {
	OperatorActions      operatorhandler.Reader
	Metrics              http.Handler
	MeasureRequests      func(http.Handler) http.Handler
	Logger               *zap.Logger
	Incidents            incidenthandler.Service
	Alerts               alerthandler.Reader
	AlertStatuses        alerthandler.StatusUpdater
	AlertSettings        alerthandler.Settings
	DetectionMode        alerthandler.DetectionMode
	CustomDetectionRules alerthandler.CustomDetectionRules
	Audit                audithandler.Service
	AuditReader          auditkubernetes.Reader
	Runtime              processhandler.Service
	Flows                flowhandler.Service
	Images               imagehandler.Service
	PodSecurity          podsecurityhandler.Reader
	Deployments          deploymenthandler.Service
	ExecMatcher          exechandler.Matcher
	PodTimeline          timelinehandler.Reader
	PodHistoryMaxWindow  time.Duration
	ReadyTimeout         time.Duration
	ImportLookupTimeout  time.Duration
	CheckReady           func(context.Context) error
	CheckRegistry        func(context.Context) error
	CheckAccounts        func(context.Context) error
	CheckBroker          func(context.Context) error
	HTTPImportToken      secret.Secret
	Accounts             *accounthandler.Handler
	RoleBindings         accounthandler.RoleBindings
	RolePermissions      accounthandler.RolePermissions
	Clusters             clusterhandler.Registry
	AgentRegistrar       clusterhandler.AgentRegistrar
	AgentRegistryTimeout time.Duration
	ReportStaleIntervals int32
	IsClusterEnabled     func(context.Context, uuid.UUID) (bool, error)

	DetectionPreview          alerthandler.DetectionPreview
	DetectionPreviewMaxWindow time.Duration
}

func New(config Config) http.Handler {
	router := chi.NewRouter()
	if config.MeasureRequests != nil {
		router.Use(config.MeasureRequests)
	}
	router.Use(middleware.GetHead)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.Get("/readyz", readiness(config))
	if config.Metrics != nil {
		router.Get("/metrics", config.Metrics.ServeHTTP)
	}

	if config.Accounts != nil {
		router.Get("/auth/register", config.Accounts.Register)
		router.Get("/auth/login", config.Accounts.Login)
		router.Get(accounthandler.CallbackPath, config.Accounts.Callback)
		router.With(http.NewCrossOriginProtection().Handler).Post("/auth/logout", config.Accounts.Logout)
	}

	router.Route("/v1", func(v1 chi.Router) {
		registerV1(v1, config)
	})

	return router
}
