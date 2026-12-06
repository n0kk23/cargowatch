package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/clusterregistry"
	"cargowatch/internal/eventstore"
)

func migrate(args []string, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	restoreHistory := flags.String("restore-history", "", "JSON object mapping legacy cluster IDs to registered cluster UUIDs. Run with event writers stopped. Use {} to keep existing registered IDs.")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: cargowatch migrate")
	}

	clickhouseDSN := os.Getenv("CARGOWATCH_CLICKHOUSE_DSN")
	postgresDSN := os.Getenv("CARGOWATCH_POSTGRES_DSN")
	var mapping map[string]uuid.UUID
	if *restoreHistory != "" {
		if postgresDSN == "" {
			return errors.New("restoring legacy history requires CARGOWATCH_POSTGRES_DSN")
		}
		raw, err := os.ReadFile(*restoreHistory)
		if err != nil {
			return fmt.Errorf("read legacy cluster mapping: %w", err)
		}
		if err := json.Unmarshal(raw, &mapping); err != nil {
			return fmt.Errorf("decode legacy cluster mapping: %w", err)
		}
		if mapping == nil {
			return errors.New("legacy cluster mapping must be a JSON object")
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := eventstore.Migrate(ctx, clickhouseDSN); err != nil {
		return err
	}
	if postgresDSN != "" {
		if err := clusterregistry.Migrate(ctx, postgresDSN); err != nil {
			return err
		}
	}

	store, err := eventstore.Open(clickhouseDSN)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	if mapping == nil {
		present, err := store.HasLegacyHistory(ctx)
		if err != nil {
			return err
		}
		if present {
			_, err = fmt.Fprintln(diagnostics, "Legacy event tables contain rows. To restore history, run migrate -restore-history with a verified cluster mapping.")
			return err
		}
		return nil
	}
	registry, err := clusterregistry.Open(postgresDSN)
	if err != nil {
		return err
	}
	defer func() { _ = registry.Close() }()

	restoreCtx, stop := context.WithTimeout(context.Background(), 30*time.Minute)
	defer stop()
	return store.RestoreLegacyHistory(restoreCtx, mapping, registry.FindLegacyClusterOrganization)
}
