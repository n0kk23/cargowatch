package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/account/oidc"
	accountservice "cargowatch/internal/account/service"
	clusterservice "cargowatch/internal/cluster/service"
	"cargowatch/internal/config"
	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert/alertmanager"
	alertservice "cargowatch/internal/event/alert/service"
	auditkubernetes "cargowatch/internal/event/audit/kubernetes"
	auditservice "cargowatch/internal/event/audit/service"
	deploymentservice "cargowatch/internal/event/deployment/service"
	execservice "cargowatch/internal/event/exec/service"
	flowservice "cargowatch/internal/event/flow/service"
	imageservice "cargowatch/internal/event/image/service"
	incidentservice "cargowatch/internal/event/incident/service"
	operatorservice "cargowatch/internal/event/operator/service"
	podsecurityservice "cargowatch/internal/event/podsecurity/service"
	processservice "cargowatch/internal/event/process/service"
	timelineservice "cargowatch/internal/event/timeline/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/ingest"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
	"cargowatch/internal/telemetry"
)

func serve(args []string, diagnostics io.Writer, logger *zap.Logger) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP listen address")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: cargowatch [-listen ADDRESS]")
	}

	settings, err := config.LoadServer()
	if err != nil {
		return err
	}

	db := eventstore.Open(settings.Database.ClickHouse)
	defer func() { _ = db.Close() }()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mode := alertservice.NewDetectionMode(db, settings.EventStoreTimeouts)

	audit := auditservice.New(db, settings.EventStoreTimeouts)
	auditReader := auditkubernetes.Reader{CaptureExecCommand: settings.AuditExecCommand}
	images := imageservice.New(db, settings.EventStoreTimeouts)
	podSecurity := podsecurityservice.New(db, settings.PodSecurityDBTimeout)
	deployments := deploymentservice.New(db, settings.EventStoreTimeouts)
	processes := processservice.New(db, settings.EventStoreTimeouts)
	flows := flowservice.New(db, settings.EventStoreTimeouts)

	// Operators can investigate past alerts even when new detections are disabled.
	alerts := alertservice.New(db, db, settings.AlertStatusScanLimit, event.StoreTimeouts{Read: settings.EventStoreTimeouts.Read, Write: settings.AlertStatusTimeout})
	clusters := clusterservice.New(db, settings.RegistryTimeout)

	checkReady := func(ctx context.Context) error {
		enabled, err := mode.DetectionEnabled(ctx)
		if err != nil {
			return err
		}
		if enabled {
			return db.Check(ctx)
		}
		return db.CheckEvents(ctx)
	}

	api := httpapi.Config{
		OperatorActions:      operatorservice.New(db, settings.EventStoreTimeouts.Read),
		Logger:               logger,
		HTTPImportToken:      settings.HTTPImportToken,
		ImportLookupTimeout:  settings.RegistryTimeout,
		ReadyTimeout:         settings.HTTP.ReadyTimeout,
		Alerts:               alerts,
		AlertStatuses:        alerts,
		DetectionMode:        mode,
		Incidents:            incidentservice.New(db, alerts, settings.EventStoreTimeouts, settings.IncidentMaxAlerts),
		Audit:                audit,
		AuditReader:          auditReader,
		Runtime:              processes,
		Flows:                flows,
		Images:               images,
		PodSecurity:          podSecurity,
		Deployments:          deployments,
		ExecMatcher:          execservice.New(db, settings.ExecNetworkFlowLimit, settings.EventStoreTimeouts.Read),
		PodTimeline:          timelineservice.New(db, settings.EventStoreTimeouts.Read),
		PodHistoryMaxWindow:  settings.PodHistoryMaxWindow,
		CheckReady:           checkReady,
		CheckRegistry:        db.CheckRegistry,
		Clusters:             clusters,
		AgentRegistrar:       db,
		AgentRegistryTimeout: settings.RegistryTimeout,
		ReportStaleIntervals: settings.ReportStaleIntervals,
		IsClusterEnabled:     clusters.IsClusterEnabled,
	}

	var metrics *telemetry.Metrics
	var deliveryObserver ingestservice.DeliveryObserver
	var eventObserver ingest.EventWriteObserver
	var detectionObserver detection.Observer
	if settings.HTTP.MetricsEnabled {
		metrics = telemetry.New(string(settings.Broker.Type))
		deliveryObserver, eventObserver, detectionObserver = metrics, metrics, metrics
	}

	engine, err := detection.LoadRules(settings.DetectionRulesFile)
	if err != nil {
		return err
	}

	initCtx, cancelInit := context.WithTimeout(ctx, settings.EventStoreTimeouts.Write)
	err = db.InitializeDetectionMode(initCtx, settings.InitialAlertsEnabled)
	cancelInit()
	if err != nil {
		return fmt.Errorf("initialize detection mode: %w", secret.RedactError(err))
	}
	customRules := detection.NewManagedRules(engine, db, settings.EventStoreTimeouts)
	detector := detection.NewService(customRules, execservice.NewSequenceMatcher(db, settings.ExecSequenceQuerySize), db, db, settings.DetectionTimeout, detectionObserver, logger)

	var channels []string
	if settings.Alertmanager != nil {
		channels = settings.Alertmanager.Channels
	}
	api.AlertSettings = alertservice.NewSettings(db, customRules, channels, settings.EventStoreTimeouts)
	api.CustomDetectionRules = customRules
	api.DetectionPreview = detection.NewPreview(db, settings.DetectionPreviewTimeout, settings.DetectionPreviewMaxEvents)
	api.DetectionPreviewMaxWindow = settings.DetectionPreviewMaxWindow

	if settings.OIDC != nil {
		provider, secure, err := oidc.New(ctx, *settings.OIDC, accounthandler.CallbackPath)
		if err != nil {
			return err
		}
		issuer := settings.OIDC.Issuer.String()
		accounts := eventstore.NewAccountStore(db, issuer, settings.OIDCAdminGroup)
		api.Accounts = accounthandler.New(provider, accountservice.New(accounts), secure)
		api.RoleBindings = accountservice.NewRoleBindings(accounts, issuer, settings.RegistryTimeout)
		api.RolePermissions = accountservice.NewRolePermissions(accounts, settings.RegistryTimeout)
		api.CheckAccounts = accounts.Check
	}

	broker, err := openBroker(ctx, settings.Broker, db, deliveryObserver, logger)
	if err != nil {
		return err
	}
	defer broker.close()
	api.CheckBroker = broker.check

	var acceptor ingest.BatchAcceptor = ingestservice.New(db, broker.publisher, settings.IngestAcceptTimeout)
	if metrics != nil {
		metrics.RegisterAgentHealth(clusters.ListClusters, settings.ReportStaleIntervals)
		api.Metrics = metrics.Handler(broker.consumer.Lag, settings.HTTP.MetricsBrokerTimeout)
		api.MeasureRequests = metrics.MeasureHTTP
		acceptor = metrics.MeasureAcceptance(acceptor)
	}
	transport, err := ingest.Open(ctx, settings.GRPC, acceptor, db, logger)
	if err != nil {
		return err
	}

	processor := ingest.NewProcessor(audit, auditReader, deployments, processes, flows, images, podSecurity, detector, mode, eventObserver, logger)
	process := processor.Process
	if metrics != nil {
		process = metrics.MeasureProcessing(process)
	}
	process = ingest.TrackProgress(process, db, settings.IngestProgressTimeout, logger)
	group, groupCtx := errgroup.WithContext(ctx)
	logger.Info("Starting CargoWatch gRPC ingest", zap.String("address", settings.GRPC.Address))
	group.Go(func() error { return transport.Run(groupCtx) })
	group.Go(func() error { return broker.consumer.Run(groupCtx, process, logger) })

	if options := settings.Alertmanager; options != nil && len(options.Channels) != 0 {
		delivery := alertmanager.Delivery{
			Store:     db,
			Enabled:   mode.DetectionEnabled,
			Client:    alertmanager.NewClient(options.Client),
			Logger:    logger,
			Timeouts:  settings.EventStoreTimeouts,
			Interval:  options.PollInterval,
			BatchSize: options.BatchSize,
			Channels:  options.Channels,
		}
		logger.Info("Starting Alertmanager delivery")
		group.Go(func() error { return delivery.Run(groupCtx) })
	}

	server := http.Server{
		Addr:              *listen,
		Handler:           httpapi.New(api),
		ReadHeaderTimeout: settings.HTTP.ReadHeaderTimeout,
		ReadTimeout:       settings.HTTP.ReadTimeout,
		WriteTimeout:      settings.HTTP.WriteTimeout,
		IdleTimeout:       settings.HTTP.IdleTimeout,
	}
	logger.Info("Starting CargoWatch HTTP server", zap.String("address", *listen))
	group.Go(func() error { return runServer(groupCtx, &server, settings.HTTP.ShutdownTimeout) })
	return group.Wait()
}

func runServer(ctx context.Context, server *http.Server, shutdownTimeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}
