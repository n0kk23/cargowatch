package main

import (
	"errors"
	"fmt"

	"github.com/caarlos0/env/v11"

	"cargowatch/internal/secret"
)

type databaseEnv struct {
	ClickHouseDSN envSecret `env:"CARGOWATCH_CLICKHOUSE_DSN,required,notEmpty"`
	PostgresDSN   envSecret `env:"CARGOWATCH_POSTGRES_DSN,required,notEmpty"`
}

type serveEnv struct {
	Database    databaseEnv
	Broker      brokerEnv
	GRPC        grpcEnv
	OIDC        oidcEnv
	AuthEnabled string `env:"CARGOWATCH_AUTH_ENABLED" envDefault:"true"`
}

type grpcEnv struct {
	Address         string    `env:"CARGOWATCH_GRPC_ADDR,required,notEmpty"`
	CertificatePath string    `env:"CARGOWATCH_GRPC_CERT,required,notEmpty"`
	KeyPath         envSecret `env:"CARGOWATCH_GRPC_KEY,required,notEmpty"`
	ClientCAPath    string    `env:"CARGOWATCH_GRPC_CLIENT_CA,required,notEmpty"`
}

type oidcEnv struct {
	Issuer       string    `env:"CARGOWATCH_OIDC_ISSUER"`
	ClientID     string    `env:"CARGOWATCH_OIDC_CLIENT_ID"`
	ClientSecret envSecret `env:"CARGOWATCH_OIDC_CLIENT_SECRET"`
	PublicURL    string    `env:"CARGOWATCH_PUBLIC_URL"`
}

// Keep environment decoding separate from Secret's explicit construction API.
type envSecret struct {
	secret.Secret
}

func (s *envSecret) UnmarshalText(value []byte) error {
	s.Secret = secret.New(string(value))
	return nil
}

func readEnv[T any]() (T, error) {
	config, err := env.ParseAs[T]()
	if err == nil {
		return config, nil
	}

	var zero T
	// Parser errors can contain raw environment values.
	if invalid, ok := errors.AsType[env.ParseError](err); ok {
		return zero, fmt.Errorf("invalid environment value for %s", invalid.Name)
	}
	if missing, ok := errors.AsType[env.VarIsNotSetError](err); ok {
		return zero, fmt.Errorf("%s is required", missing.Key)
	}
	if empty, ok := errors.AsType[env.EmptyVarError](err); ok {
		return zero, fmt.Errorf("%s is required", empty.Key)
	}
	return zero, errors.New("could not load environment configuration")
}
