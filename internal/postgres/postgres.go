package postgres

import (
	"context"
	"database/sql"
	"embed"
	"io/fs"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"cargowatch/internal/postgres/queries"
)

//go:embed sql/migrations/*.sql
var migrationFiles embed.FS

func Open(dsn string) (*sql.DB, error) {
	return sql.Open("pgx", dsn)
}

func CheckRegistry(ctx context.Context, db *sql.DB) error {
	return queries.New(db).CheckRegistry(ctx)
}

func Migrate(ctx context.Context, dsn string) error {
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
	return err
}
