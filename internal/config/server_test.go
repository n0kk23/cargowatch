package config

import (
	"strings"
	"testing"

	"github.com/caarlos0/env/v11"
)

func TestServerOIDCDependsOnAuthSetting(t *testing.T) {
	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_CLICKHOUSE_DSN": "clickhouse://db.example.test:9000/cargowatch",
		"CARGOWATCH_POSTGRES_DSN":   "postgres://app@db.example.test:5432/cargowatch?sslmode=disable",
		"CARGOWATCH_BROKER_URL":     "nats://broker.example.test:4222",
		"CARGOWATCH_GRPC_ADDR":      "127.0.0.1:50051",
		"CARGOWATCH_GRPC_CERT":      "server.crt",
		"CARGOWATCH_GRPC_KEY":       "server.key",
		"CARGOWATCH_GRPC_CLIENT_CA": "ca.crt",
	}}
	settings, err := parseEnv[serverEnv](options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := settings.config(); err == nil || !strings.Contains(err.Error(), "CARGOWATCH_OIDC_ISSUER") {
		t.Fatal("default configuration should require an OIDC issuer")
	}

	options.Environment["CARGOWATCH_AUTH_ENABLED"] = "false"
	settings, err = parseEnv[serverEnv](options)
	if err != nil {
		t.Fatal(err)
	}
	server, err := settings.config()
	if err != nil {
		t.Fatal(err)
	}
	if server.OIDC != nil || server.GRPC.KeyPath.Reveal() != options.Environment["CARGOWATCH_GRPC_KEY"] {
		t.Fatal("expected disabled OIDC and configured gRPC")
	}
}
