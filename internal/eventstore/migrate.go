package eventstore

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/pressly/goose/v3"

	"cargowatch/internal/secret"
)

//go:embed sql/migrations/*.sql
var migrationFiles embed.FS

func Migrate(ctx context.Context, config Config) error {
	migrations, err := fs.Sub(migrationFiles, "sql/migrations")
	if err != nil {
		return err
	}
	db := Open(config)
	provider, err := goose.NewProvider(goose.DialectClickHouse, db.conn, migrations)
	if err != nil {
		_ = db.Close()
		return err
	}
	defer func() { _ = provider.Close() }()

	_, err = provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("migrate ClickHouse: %w", secret.RedactError(err))
	}
	// The old migration history shares version numbers with the new baseline.
	// Verify the registry tables before reporting success.
	if err := db.CheckRegistry(ctx); err != nil {
		return fmt.Errorf("verify registry schema (use a fresh ClickHouse database for the new baseline): %w", secret.RedactError(err))
	}
	return nil
}
