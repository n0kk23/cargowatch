package clusterregistry

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"io/fs"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"cargowatch/internal/clusterregistry/queries"
)

//go:embed sql/migrations/*.sql
var migrationFiles embed.FS

type Postgres struct {
	db      *sql.DB
	queries *queries.Queries
}

func Open(dsn string) (*Postgres, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	return &Postgres{db: db, queries: queries.New(db)}, nil
}

func (p *Postgres) Close() error {
	return p.db.Close()
}

func (p *Postgres) FindEnabledClusterOrganization(ctx context.Context, clusterID string) (string, error) {
	id, err := uuid.Parse(clusterID)
	if err != nil || id.String() != clusterID {
		return "", nil
	}
	organizationID, err := p.queries.FindEnabledClusterOrganization(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return organizationID, err
}

func (p *Postgres) FindLegacyClusterOrganization(ctx context.Context, clusterID uuid.UUID) (uuid.UUID, error) {
	organizationID, err := p.queries.FindClusterOrganization(ctx, clusterID)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, nil
	}
	return organizationID, err
}

func Migrate(ctx context.Context, dsn string) error {
	migrations, err := fs.Sub(migrationFiles, "sql/migrations")
	if err != nil {
		return err
	}

	db, err := sql.Open("pgx", dsn)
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
