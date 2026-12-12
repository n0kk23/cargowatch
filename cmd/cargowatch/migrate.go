package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"time"

	"cargowatch/internal/eventstore"
	"cargowatch/internal/postgres"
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

	config, err := readEnv[databaseEnv]()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := eventstore.Migrate(ctx, config.ClickHouseDSN.Secret); err != nil {
		return err
	}
	return postgres.Migrate(ctx, config.PostgresDSN.Secret)
}
