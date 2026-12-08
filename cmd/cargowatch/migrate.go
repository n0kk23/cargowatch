package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"cargowatch/internal/eventstore"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
)

func migrate(args []string, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	timeout := flags.Duration("timeout", 30*time.Second, "maximum time for both database migrations")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: cargowatch migrate [-timeout DURATION]")
	}
	if *timeout <= 0 {
		return errors.New("migration timeout must be positive")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := eventstore.Migrate(ctx, secret.New(os.Getenv("CARGOWATCH_CLICKHOUSE_DSN"))); err != nil {
		return err
	}
	if dsn := secret.New(os.Getenv("CARGOWATCH_POSTGRES_DSN")); !dsn.IsEmpty() {
		return postgres.Migrate(ctx, dsn)
	}
	return nil
}
