package config

import (
	"errors"
	"strings"
	"testing"

	"github.com/caarlos0/env/v11"
)

func TestLoadServerRequiresBrokerChoice(t *testing.T) {
	const brokerType = "CARGOWATCH_BROKER_TYPE"

	for _, value := range []string{"", "rabbitmq"} {
		t.Run("value="+value, func(t *testing.T) {
			t.Setenv(brokerType, value)
			t.Setenv("CARGOWATCH_BROKER_URL", "")
			if _, err := LoadServer(); !errors.Is(err, errBrokerType) {
				t.Fatalf("LoadServer error = %v, want a broker choice error", err)
			}
		})
	}
}

func TestServerOIDCDependsOnAuthSetting(t *testing.T) {
	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_CLICKHOUSE_DSN": "clickhouse://db.example.test:9000/cargowatch",
		"CARGOWATCH_POSTGRES_DSN":   "postgres://app@db.example.test:5432/cargowatch?sslmode=disable",
		"CARGOWATCH_BROKER_URL":     "nats://broker.example.test:4222",
		"CARGOWATCH_GRPC_ADDR":      "127.0.0.1:50051",
	}}
	settings, err := parseEnv[serverEnv](options)
	if err != nil {
		t.Fatal(err)
	}
	if settings.GRPC.TLSDirectory != "/etc/cargowatch/tls" {
		t.Fatalf("unexpected default TLS directory: %q", settings.GRPC.TLSDirectory)
	}
	if _, err := settings.config(NATS); err == nil || !strings.Contains(err.Error(), "CARGOWATCH_OIDC_ISSUER") {
		t.Fatal("default configuration should require an OIDC issuer")
	}

	options.Environment["CARGOWATCH_AUTH_ENABLED"] = "false"
	options.Environment["CARGOWATCH_TLS_DIR"] = "/srv/cargowatch/tls"
	settings, err = parseEnv[serverEnv](options)
	if err != nil {
		t.Fatal(err)
	}
	server, err := settings.config(NATS)
	if err != nil {
		t.Fatal(err)
	}
	if server.OIDC != nil || server.GRPC.TLSDirectory != options.Environment["CARGOWATCH_TLS_DIR"] {
		t.Fatal("expected disabled OIDC and the configured TLS directory")
	}
}
