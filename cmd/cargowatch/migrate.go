package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"cargowatch/internal/clusterregistry"
	"cargowatch/internal/eventstore"
)

func migrate(args []string, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	flags.SetOutput(diagnostics)

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: cargowatch migrate")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := eventstore.Migrate(ctx, os.Getenv("CARGOWATCH_CLICKHOUSE_DSN")); err != nil {
		return err
	}
	if dsn := os.Getenv("CARGOWATCH_POSTGRES_DSN"); dsn != "" {
		return clusterregistry.Migrate(ctx, dsn)
	}
	return nil
}
