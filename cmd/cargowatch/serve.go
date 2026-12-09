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
	auditservice "cargowatch/internal/event/audit/service"
	deploymentservice "cargowatch/internal/event/deployment/service"
	execservice "cargowatch/internal/event/exec/service"
	imageservice "cargowatch/internal/event/image/service"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/ingest"
	"cargowatch/internal/ingest/nats"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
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

	db, err := eventstore.Open(secret.New(os.Getenv("CARGOWATCH_CLICKHOUSE_DSN")))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	audit := auditservice.New(db)
	images := imageservice.New(db)
	deployments := deploymentservice.New(db)
	processes := processservice.New(db)
	config := httpapi.Config{
		Logger:      logger,
		Audit:       audit,
		Runtime:     processes,
		Images:      images,
		Deployments: deployments,
		ExecMatcher: execservice.New(db),
		CheckReady:  db.Check,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	issuer := os.Getenv("CARGOWATCH_OIDC_ISSUER")
	var agents *postgres.AgentStore
	if dsn := secret.New(os.Getenv("CARGOWATCH_POSTGRES_DSN")); !dsn.IsEmpty() {
		registryDB, err := postgres.Open(dsn)
		if err != nil {
			return err
		}
		defer func() { _ = registryDB.Close() }()

		clusters := clusterservice.New(postgres.NewClusterStore(registryDB))
		config.Clusters = clusters
		config.IsClusterEnabled = clusters.IsClusterEnabled
		config.RegistryAuth = httpapi.RegistryAuthStub{}
		config.CheckRegistry = func(ctx context.Context) error { return postgres.CheckRegistry(ctx, registryDB) }
		agents = postgres.NewAgentStore(registryDB)
		if issuer != "" {
			provider, secure, err := keycloak.New(ctx, keycloak.Config{
				Issuer:       issuer,
				ClientID:     os.Getenv("CARGOWATCH_OIDC_CLIENT_ID"),
				ClientSecret: secret.New(os.Getenv("CARGOWATCH_OIDC_CLIENT_SECRET")),
				PublicURL:    os.Getenv("CARGOWATCH_PUBLIC_URL"),
			}, accounthandler.CallbackPath)
			if err != nil {
				return err
			}
			accounts := postgres.NewAccountStore(registryDB)
			config.Accounts = accounthandler.New(provider, accountservice.New(accounts), secure)
			config.CheckAccounts = accounts.Check
		}
	} else if issuer != "" {
		return errors.New("CARGOWATCH_OIDC_ISSUER requires CARGOWATCH_POSTGRES_DSN")
	}

	group, groupCtx := errgroup.WithContext(ctx)
	if brokerURL := secret.New(os.Getenv("CARGOWATCH_BROKER_URL")); !brokerURL.IsEmpty() {
		grpcAddress := os.Getenv("CARGOWATCH_GRPC_ADDR")
		if grpcAddress == "" {
			return errors.New("CARGOWATCH_BROKER_URL requires CARGOWATCH_GRPC_ADDR")
		}
		if agents == nil {
			return errors.New("CARGOWATCH_BROKER_URL requires CARGOWATCH_POSTGRES_DSN")
		}

		broker, err := nats.Open(groupCtx, brokerURL, secret.New(os.Getenv("CARGOWATCH_BROKER_CREDENTIALS")), logger)
		if err != nil {
			return err
		}
		defer broker.Close()

		consumer, err := broker.OpenConsumer(groupCtx)
		if err != nil {
			return err
		}
		config.CheckBroker = consumer.Check
		transport, err := ingest.Open(groupCtx, ingest.Config{
			Address:         grpcAddress,
			CertificatePath: os.Getenv("CARGOWATCH_GRPC_CERT"),
			KeyPath:         secret.New(os.Getenv("CARGOWATCH_GRPC_KEY")),
			ClientCAPath:    os.Getenv("CARGOWATCH_GRPC_CLIENT_CA"),
		}, ingestservice.New(agents, broker), logger)
		if err != nil {
			return err
		}
		logger.Info("Starting CargoWatch gRPC ingest", zap.String("address", grpcAddress))
		group.Go(func() error { return transport.Run(groupCtx) })
		processor := ingest.NewProcessor(audit, deployments, processes, logger)
		group.Go(func() error { return consumer.Run(groupCtx, processor.Process, logger) })
	}

	server := http.Server{
		Addr:              *listen,
		Handler:           httpapi.New(config),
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
