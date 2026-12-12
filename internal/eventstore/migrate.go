package eventstore

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/ClickHouse/clickhouse-go/v2"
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
	conn := clickhouse.OpenDB(config.options)
	provider, err := goose.NewProvider(goose.DialectClickHouse, conn, migrations)
	if err != nil {
		_ = conn.Close()
		return err
	}
	defer func() { _ = provider.Close() }()

	_, err = provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("migrate ClickHouse: %w", secret.RedactError(err))
	}
	return nil
}
