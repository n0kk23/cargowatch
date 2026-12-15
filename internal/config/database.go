package config

import (
	"fmt"

	"cargowatch/internal/eventstore"
)

type Database struct {
	ClickHouse eventstore.Config
}

type databaseEnv struct {
	ClickHouseDSN envSecret `env:"CARGOWATCH_CLICKHOUSE_DSN,required,notEmpty"`
}

func LoadDatabase() (Database, error) {
	settings, err := readEnv[databaseEnv]()
	if err != nil {
		return Database{}, err
	}
	return settings.config()
}

func (settings databaseEnv) config() (Database, error) {
	clickHouse, err := eventstore.ParseDSN(settings.ClickHouseDSN.Secret)
	if err != nil {
		return Database{}, fmt.Errorf("CARGOWATCH_CLICKHOUSE_DSN: %w", err)
	}
	return Database{ClickHouse: clickHouse}, nil
}
