package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"cargowatch/internal/config"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/postgres"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal(err)
	}
	if err := config.LoadDotEnv(); err != nil {
		logger.Fatal("Failed to load configuration", zap.Error(err))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := migrate(ctx, os.Args[1:], os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Fatal("CargoWatch migrations failed", zap.Error(err))
	}
	_ = logger.Sync()
}

func migrate(ctx context.Context, args []string, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("cargowatch-migrate", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	timeout := flags.Duration("timeout", 30*time.Second, "maximum time for both database migrations")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: cargowatch-migrate [-timeout DURATION]")
	}
	if *timeout <= 0 {
		return errors.New("migration timeout must be positive")
	}

	settings, err := config.LoadDatabase()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if err := eventstore.Migrate(ctx, settings.ClickHouse); err != nil {
		return err
	}
	return postgres.Migrate(ctx, settings.Postgres)
}
