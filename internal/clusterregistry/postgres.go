package clusterregistry

import (
	"context"
	"database/sql"
	"embed"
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

func (p *Postgres) ListImageClusters(ctx context.Context) ([]Cluster, error) {
	rows, err := p.queries.ListImageClusters(ctx)
	if err != nil {
		return nil, err
	}
	clusters := make([]Cluster, 0, len(rows))
	for _, row := range rows {
		clusters = append(clusters, Cluster{ID: row.ID, OrganizationID: row.OrganizationID, KubeconfigPath: row.KubeconfigPath})
	}
	return clusters, nil
}

func (p *Postgres) IsEnabled(ctx context.Context, clusterID string) (bool, error) {
	id, err := uuid.Parse(clusterID)
	if err != nil || id.String() != clusterID {
		return false, nil
	}
	return p.queries.IsClusterEnabled(ctx, id)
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
