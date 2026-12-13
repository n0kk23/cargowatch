package config

import (
	"fmt"

	"cargowatch/internal/eventstore"
	"cargowatch/internal/postgres"
)

type Database struct {
	ClickHouse eventstore.Config
	Postgres   postgres.Config
}

type databaseEnv struct {
	ClickHouseDSN envSecret `env:"CARGOWATCH_CLICKHOUSE_DSN,required,notEmpty"`
	PostgresDSN   envSecret `env:"CARGOWATCH_POSTGRES_DSN,required,notEmpty"`
}

func LoadDatabase() (Database, error) {
	settings, err := readEnv[databaseEnv]()
	if err != nil {
		return Database{}, err
	}
	return settings.config()
}

func LoadPostgres() (postgres.Config, error) {
	settings, err := readEnv[struct {
		PostgresDSN envSecret `env:"CARGOWATCH_POSTGRES_DSN,required,notEmpty"`
	}]()
	if err != nil {
		return postgres.Config{}, err
	}
	db, err := postgres.ParseDSN(settings.PostgresDSN.Secret)
	if err != nil {
		return postgres.Config{}, fmt.Errorf("CARGOWATCH_POSTGRES_DSN: %w", err)
	}
	return db, nil
}

func (settings databaseEnv) config() (Database, error) {
	clickHouse, err := eventstore.ParseDSN(settings.ClickHouseDSN.Secret)
	if err != nil {
		return Database{}, fmt.Errorf("CARGOWATCH_CLICKHOUSE_DSN: %w", err)
	}
	registry, err := postgres.ParseDSN(settings.PostgresDSN.Secret)
	if err != nil {
		return Database{}, fmt.Errorf("CARGOWATCH_POSTGRES_DSN: %w", err)
	}
	return Database{ClickHouse: clickHouse, Postgres: registry}, nil
}

type RoleBindings struct {
	Postgres postgres.Config
	Issuer   string
}

func LoadRoleBindings() (RoleBindings, error) {
	settings, err := readEnv[struct {
		PostgresDSN envSecret `env:"CARGOWATCH_POSTGRES_DSN,required,notEmpty"`
		Issuer      string    `env:"CARGOWATCH_OIDC_ISSUER,required,notEmpty"`
	}]()
	if err != nil {
		return RoleBindings{}, err
	}
	issuer, err := parseOIDCURL(settings.Issuer)
	if err != nil {
		return RoleBindings{}, fmt.Errorf("CARGOWATCH_OIDC_ISSUER: %w", err)
	}
	db, err := postgres.ParseDSN(settings.PostgresDSN.Secret)
	if err != nil {
		return RoleBindings{}, fmt.Errorf("CARGOWATCH_POSTGRES_DSN: %w", err)
	}
	return RoleBindings{Postgres: db, Issuer: issuer.String()}, nil
}
