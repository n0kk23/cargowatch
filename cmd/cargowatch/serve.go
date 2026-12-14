package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/account/keycloak"
	accountservice "cargowatch/internal/account/service"
	clusterservice "cargowatch/internal/cluster/service"
	"cargowatch/internal/config"
	"cargowatch/internal/detection"
	alertservice "cargowatch/internal/event/alert/service"
	auditkubernetes "cargowatch/internal/event/audit/kubernetes"
	auditservice "cargowatch/internal/event/audit/service"
	deploymentservice "cargowatch/internal/event/deployment/service"
	execservice "cargowatch/internal/event/exec/service"
	flowservice "cargowatch/internal/event/flow/service"
	imageservice "cargowatch/internal/event/image/service"
	podsecurityservice "cargowatch/internal/event/podsecurity/service"
	processservice "cargowatch/internal/event/process/service"
	timelineservice "cargowatch/internal/event/timeline/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/ingest"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres"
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

	engine, err := detection.LoadRules(settings.DetectionRulesFile)
	if err != nil {
		return err
	}

	db := eventstore.Open(settings.Database.ClickHouse)
	defer func() { _ = db.Close() }()
	audit := auditservice.New(db)
	auditReader := auditkubernetes.Reader{CaptureExecCommand: settings.AuditExecCommand}
	images := imageservice.New(db)
	podSecurity := podsecurityservice.New(db, settings.PodSecurityDBTimeout)
	deployments := deploymentservice.New(db)
	processes := processservice.New(db)
	flows := flowservice.New(db)
	registryDB := postgres.Open(settings.Database.Postgres)
	defer func() { _ = registryDB.Close() }()

	alerts := alertservice.New(db, postgres.NewAlertStatusStore(registryDB), settings.AlertStatusScanLimit)
	clusterStore := postgres.NewClusterStore(registryDB)
	clusters := clusterservice.New(clusterStore)
	api := httpapi.Config{
		Logger:               logger,
		Alerts:               alerts,
		AlertStatuses:        alerts,
		Audit:                audit,
		AuditReader:          auditReader,
		Runtime:              processes,
		Flows:                flows,
		Images:               images,
		PodSecurity:          podSecurity,
		Deployments:          deployments,
		ExecMatcher:          execservice.New(db, settings.ExecNetworkFlowLimit),
		PodTimeline:          timelineservice.New(db),
		PodHistoryMaxWindow:  settings.PodHistoryMaxWindow,
		CheckReady:           db.Check,
		CheckRegistry:        func(ctx context.Context) error { return postgres.CheckRegistry(ctx, registryDB) },
		Clusters:             clusters,
		ReportStaleIntervals: settings.ReportStaleIntervals,
		IsClusterEnabled:     clusters.IsClusterEnabled,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if settings.OIDC != nil {
		provider, secure, err := keycloak.New(ctx, *settings.OIDC, accounthandler.CallbackPath)
		if err != nil {
			return err
		}
		accounts := postgres.NewAccountStore(registryDB)
		api.Accounts = accounthandler.New(provider, accountservice.New(accounts), secure)
		api.CheckAccounts = accounts.Check
	}

	broker, err := openBroker(ctx, settings.Broker, registryDB, logger)
	if err != nil {
		return err
	}
	defer broker.close()
	api.CheckBroker = broker.consumer.Check

	agents := postgres.NewAgentStore(registryDB)
	transport, err := ingest.Open(ctx, settings.GRPC, ingestservice.New(agents, broker.publisher), agents, logger)
	if err != nil {
		return err
	}

	detector := detection.NewService(engine, execservice.NewSequenceMatcher(db), db, settings.DetectionTimeout, logger)
	processor := ingest.NewProcessor(audit, auditReader, deployments, processes, flows, images, podSecurity, detector, logger)
	process := ingest.TrackProgress(processor.Process, clusterStore, settings.IngestProgressTimeout, logger)
	group, groupCtx := errgroup.WithContext(ctx)
	logger.Info("Starting CargoWatch gRPC ingest", zap.String("address", settings.GRPC.Address))
	group.Go(func() error { return transport.Run(groupCtx) })
	group.Go(func() error { return broker.consumer.Run(groupCtx, process, logger) })
	if broker.cleanup != nil {
		group.Go(func() error { return broker.cleanup(groupCtx) })
	}

	server := http.Server{
		Addr:              *listen,
		Handler:           httpapi.New(api),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	logger.Info("Starting CargoWatch HTTP server", zap.String("address", *listen))
	group.Go(func() error { return runServer(groupCtx, &server) })
	return group.Wait()
}

func runServer(ctx context.Context, server *http.Server) error {
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}
