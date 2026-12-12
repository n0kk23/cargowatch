package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	"cargowatch/internal/detection"
	auditservice "cargowatch/internal/event/audit/service"
	deploymentservice "cargowatch/internal/event/deployment/service"
	execservice "cargowatch/internal/event/exec/service"
	flowservice "cargowatch/internal/event/flow/service"
	imageservice "cargowatch/internal/event/image/service"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/ingest"
	"cargowatch/internal/ingest/kafka"
	"cargowatch/internal/ingest/nats"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
)

const (
	NatsScheme  = "nats"
	KafkaScheme = "kafka"
)

type consumer interface {
	Check(context.Context) error
	Run(context.Context, func(context.Context, ingestservice.AcceptedBatch) error, *zap.Logger) error
}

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

	authEnabled := true
	if value, ok := os.LookupEnv("CARGOWATCH_AUTH_ENABLED"); ok {
		switch value {
		case "true":
		case "false":
			authEnabled = false
		default:
			return errors.New("CARGOWATCH_AUTH_ENABLED must be true or false")
		}
	}

	brokerURL := secret.New(os.Getenv("CARGOWATCH_BROKER_URL"))
	if brokerURL.IsEmpty() {
		return errors.New("CARGOWATCH_BROKER_URL is required")
	}

	parsedURL, err := url.Parse(brokerURL.Reveal())
	if err != nil || parsedURL.Host == "" {
		return errors.New("invalid broker URL")
	}

	grpcConfig := ingest.Config{
		Address:         os.Getenv("CARGOWATCH_GRPC_ADDR"),
		CertificatePath: os.Getenv("CARGOWATCH_GRPC_CERT"),
		KeyPath:         secret.New(os.Getenv("CARGOWATCH_GRPC_KEY")),
		ClientCAPath:    os.Getenv("CARGOWATCH_GRPC_CLIENT_CA"),
	}
	if grpcConfig.Address == "" {
		return errors.New("CARGOWATCH_GRPC_ADDR is required")
	}
	if grpcConfig.CertificatePath == "" || grpcConfig.KeyPath.IsEmpty() || grpcConfig.ClientCAPath == "" {
		return errors.New("CARGOWATCH_GRPC_CERT, CARGOWATCH_GRPC_KEY and CARGOWATCH_GRPC_CLIENT_CA are required")
	}

	engine, err := detection.Compile(detection.BuiltinRules())
	if err != nil {
		return err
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
	flows := flowservice.New(db)
	registryDB, err := postgres.Open(secret.New(os.Getenv("CARGOWATCH_POSTGRES_DSN")))
	if err != nil {
		return err
	}
	defer func() { _ = registryDB.Close() }()

	clusters := clusterservice.New(postgres.NewClusterStore(registryDB))
	config := httpapi.Config{
		Logger:           logger,
		Audit:            audit,
		Runtime:          processes,
		Flows:            flows,
		Images:           images,
		Deployments:      deployments,
		ExecMatcher:      execservice.New(db),
		CheckReady:       db.Check,
		CheckRegistry:    func(ctx context.Context) error { return postgres.CheckRegistry(ctx, registryDB) },
		Clusters:         clusters,
		IsClusterEnabled: clusters.IsClusterEnabled,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if authEnabled {
		provider, secure, err := keycloak.New(ctx, keycloak.Config{
			Issuer:       os.Getenv("CARGOWATCH_OIDC_ISSUER"),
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

	brokerCtx, cancelBroker := context.WithTimeout(ctx, 15*time.Second)
	defer cancelBroker()
	var (
		broker   ingestservice.Broker
		consumer consumer
	)
	switch parsedURL.Scheme {
	case NatsScheme:
		natsBroker, err := nats.Open(
			brokerCtx,
			brokerURL,
			secret.New(os.Getenv("CARGOWATCH_BROKER_CREDENTIALS")),
			logger,
		)
		if err != nil {
			return fmt.Errorf("failed to open nats: %w", err)
		}

		defer natsBroker.Close()

		natsConsumer, err := natsBroker.OpenConsumer(brokerCtx)
		if err != nil {
			return fmt.Errorf("failed to open nats consumer: %w", err)
		}

		broker = natsBroker
		consumer = natsConsumer
	case KafkaScheme:
		kafkaBroker, err := kafka.Open(brokerCtx, parsedURL.Host)
		if err != nil {
			return err
		}
		defer kafkaBroker.Close()

		kafkaConsumer, err := kafka.OpenConsumer(brokerCtx, parsedURL.Host)
		if err != nil {
			return err
		}
		defer kafkaConsumer.Close()

		broker = kafkaBroker
		consumer = kafkaConsumer
	default:
		return fmt.Errorf("unsupported broker URL scheme: %s", parsedURL.Scheme)
	}

	cancelBroker()
	config.CheckBroker = consumer.Check

	agents := postgres.NewAgentStore(registryDB)
	transport, err := ingest.Open(ctx, grpcConfig, ingestservice.New(agents, broker), logger)
	if err != nil {
		return err
	}

	detector := detection.NewService(engine, execservice.NewSequenceMatcher(db), db, logger)
	processor := ingest.NewProcessor(audit, deployments, processes, flows, detector, logger)
	group, groupCtx := errgroup.WithContext(ctx)
	logger.Info("Starting CargoWatch gRPC ingest", zap.String("address", grpcConfig.Address))
	group.Go(func() error { return transport.Run(groupCtx) })
	group.Go(func() error { return consumer.Run(groupCtx, processor.Process, logger) })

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
