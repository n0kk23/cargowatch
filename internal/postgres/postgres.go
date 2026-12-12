package postgres

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"cargowatch/internal/postgres/queries"
	"cargowatch/internal/secret"
)

//go:embed sql/migrations/*.sql
var migrationFiles embed.FS

// Config holds driver options prepared by ParseDSN. The options can contain credentials.
type Config struct {
	connection *pgx.ConnConfig
}

func ParseDSN(dsn secret.Secret) (Config, error) {
	if dsn.IsEmpty() {
		return Config{}, errors.New("PostgreSQL DSN is required")
	}

	connection, err := pgx.ParseConfig(dsn.Reveal())
	if err != nil {
		return Config{}, fmt.Errorf("parse PostgreSQL DSN: %w", secret.RedactError(err))
	}
	return Config{connection: connection}, nil
}

func Open(config Config) *sql.DB {
	return stdlib.OpenDB(*config.connection)
}

func CheckRegistry(ctx context.Context, db *sql.DB) error {
	return queries.New(db).CheckRegistry(ctx)
}

func Migrate(ctx context.Context, config Config) error {
	migrations, err := fs.Sub(migrationFiles, "sql/migrations")
	if err != nil {
		return err
	}

	db := Open(config)
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations)
	if err != nil {
		_ = db.Close()
		return err
	}
	defer func() { _ = provider.Close() }()

	_, err = provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("migrate PostgreSQL: %w", secret.RedactError(err))
	}
	return nil
}
