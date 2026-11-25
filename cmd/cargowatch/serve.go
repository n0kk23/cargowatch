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

	"cargowatch/internal/clusterregistry"
	auditservice "cargowatch/internal/event/audit/service"
	execservice "cargowatch/internal/event/exec/service"
	"cargowatch/internal/event/image/collector"
	"cargowatch/internal/event/image/observation"
	imageservice "cargowatch/internal/event/image/service"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpapi"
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

	db, err := eventstore.Open(os.Getenv("CARGOWATCH_CLICKHOUSE_DSN"))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	images := imageservice.New(db)
	config := httpapi.Config{
		Audit:       auditservice.New(db),
		Runtime:     processservice.New(db),
		Images:      images,
		ExecMatcher: execservice.New(db),
		CheckReady:  db.Check,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if dsn := os.Getenv("CARGOWATCH_POSTGRES_DSN"); dsn != "" {
		registry, err := clusterregistry.Open(dsn)
		if err != nil {
			return err
		}
		defer func() { _ = registry.Close() }()
		config.CheckIngestCluster = registry.IsEnabled

		run := func(ctx context.Context, cluster clusterregistry.Cluster) error {
			client, err := collector.NewClient(cluster.KubeconfigPath)
			if err != nil {
				return err
			}
			ingest := func(ctx context.Context, input observation.Input) error {
				return images.IngestObservation(ctx, cluster.ID, input)
			}
			return collector.Run(
				ctx,
				client,
				ingest,
				logger.With(
					zap.String("clusterId", cluster.ID),
					zap.String("organizationId", cluster.OrganizationID),
				),
			)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			clusterregistry.Watch(
				ctx,
				registry,
				run,
				logger,
			)
		}()
		defer func() {
			stop()
			<-done
		}()
	}

	server := http.Server{
		Addr:              *listen,
		Handler:           httpapi.New(config),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	logger.Info("Starting CargoWatch HTTP server", zap.String("address", *listen))
	return runServer(ctx, &server)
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
