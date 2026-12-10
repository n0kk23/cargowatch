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

func Open(dsn secret.Secret) (*sql.DB, error) {
	if dsn.IsEmpty() {
		return nil, errors.New("CARGOWATCH_POSTGRES_DSN is required")
	}

	config, err := pgx.ParseConfig(dsn.Reveal())
	if err != nil {
		return nil, fmt.Errorf("parse CARGOWATCH_POSTGRES_DSN: %w", secret.RedactError(err))
	}
	return stdlib.OpenDB(*config), nil
}

func CheckRegistry(ctx context.Context, db *sql.DB) error {
	return queries.New(db).CheckRegistry(ctx)
}

func Migrate(ctx context.Context, dsn secret.Secret) error {
	migrations, err := fs.Sub(migrationFiles, "sql/migrations")
	if err != nil {
		return err
	}

	db, err := Open(dsn)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations)
	if err != nil {
		return err
	}

	_, err = provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("migrate PostgreSQL: %w", secret.RedactError(err))
	}
	return nil
}
