package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"cargowatch/internal/service/eventstore"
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

	db, err := eventstore.Open(os.Getenv("CARGOWATCH_CLICKHOUSE_DSN"))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return db.Migrate(ctx)
}
