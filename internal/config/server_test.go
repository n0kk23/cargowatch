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

func TestServerOptionalFeatures(t *testing.T) {
	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_CLICKHOUSE_DSN":        "clickhouse://db.example.test:9000/cargowatch",
		"CARGOWATCH_BROKER_URL":            "nats://broker.example.test:4222",
		"CARGOWATCH_GRPC_ADDR":             "127.0.0.1:50051",
		"CARGOWATCH_AUTH_ENABLED":          "false",
		"CARGOWATCH_ALERTMANAGER_URL":      "https://alerts.example.test/alertmanager",
		"CARGOWATCH_ALERTMANAGER_CHANNELS": "security-email",
	}}
	for _, enabled := range []bool{false, true} {
		if enabled {
			options.Environment["CARGOWATCH_METRICS_ENABLED"] = "true"
			options.Environment["CARGOWATCH_ALERTS_ENABLED"] = "true"
		}
		settings, err := parseEnv[serverEnv](options)
		if err != nil {
			t.Fatal(err)
		}
		server, err := settings.config(NATS)
		if err != nil {
			t.Fatal(err)
		}
		if server.HTTP.MetricsEnabled != enabled || server.InitialAlertsEnabled != enabled || server.Alertmanager == nil {
			t.Fatalf("expected metrics and the initial detection mode to be %t, with Alertmanager configured", enabled)
		}
	}
}

func TestServerValidatesOnlyConfiguredMetricsAndAlertmanagerSettings(t *testing.T) {
	const invalidValue = "unparseable-value"

	for _, test := range []struct {
		option    string
		switchEnv string
		enabled   string
	}{
		{option: "CARGOWATCH_METRICS_BROKER_TIMEOUT", switchEnv: "CARGOWATCH_METRICS_ENABLED", enabled: "true"},
		{option: "CARGOWATCH_ALERTMANAGER_TIMEOUT", switchEnv: "CARGOWATCH_ALERTMANAGER_URL", enabled: "https://alerts.example.test"},
		{option: "CARGOWATCH_ALERTMANAGER_ACTIVE_FOR", switchEnv: "CARGOWATCH_ALERTMANAGER_URL", enabled: "https://alerts.example.test"},
		{option: "CARGOWATCH_ALERTMANAGER_POLL_INTERVAL", switchEnv: "CARGOWATCH_ALERTMANAGER_URL", enabled: "https://alerts.example.test"},
		{option: "CARGOWATCH_ALERTMANAGER_BATCH_SIZE", switchEnv: "CARGOWATCH_ALERTMANAGER_URL", enabled: "https://alerts.example.test"},
	} {
		t.Run(test.option, func(t *testing.T) {
			options := env.Options{Environment: map[string]string{
				"CARGOWATCH_CLICKHOUSE_DSN": "clickhouse://db.example.test:9000/cargowatch",
				"CARGOWATCH_BROKER_URL":     "nats://broker.example.test:4222",
				"CARGOWATCH_GRPC_ADDR":      "127.0.0.1:50051",
				"CARGOWATCH_AUTH_ENABLED":   "false",
				test.option:                 invalidValue,
			}}
			settings, err := parseEnv[serverEnv](options)
			if err != nil {
				t.Fatal(err)
			}
			server, err := settings.config(NATS)
			if err != nil || server.HTTP.MetricsEnabled || server.Alertmanager != nil {
				t.Fatalf("expected startup with both features disabled, got error %v", err)
			}

			options.Environment[test.switchEnv] = test.enabled
			settings, err = parseEnv[serverEnv](options)
			if err == nil {
				_, err = settings.config(NATS)
			}
			if err == nil || !strings.Contains(err.Error(), test.option) || strings.Contains(err.Error(), invalidValue) {
				t.Fatalf("expected a redacted diagnostic for %s, got %v", test.option, err)
			}
		})
	}
}

func TestServerImportTokenLength(t *testing.T) {
	const tokenEnv = "CARGOWATCH_HTTP_IMPORT_TOKEN"

	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_CLICKHOUSE_DSN": "clickhouse://db.example.test:9000/cargowatch",
		"CARGOWATCH_BROKER_URL":     "nats://broker.example.test:4222",
		"CARGOWATCH_GRPC_ADDR":      "127.0.0.1:50051",
		"CARGOWATCH_AUTH_ENABLED":   "false",
	}}
	for _, tc := range []struct {
		name    string
		token   string
		wantErr bool
	}{
		{name: "empty"},
		{name: "short", token: strings.Repeat("t", minHTTPImportTokenBytes-1), wantErr: true},
		{name: "minimum", token: strings.Repeat("t", minHTTPImportTokenBytes)},
		{name: "longer", token: strings.Repeat("t", minHTTPImportTokenBytes+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options.Environment[tokenEnv] = tc.token
			settings, err := parseEnv[serverEnv](options)
			if err != nil {
				t.Fatal(err)
			}

			server, err := settings.config(NATS)
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), tokenEnv) {
					t.Fatalf("config error = %v, want token length error", err)
				}
				if strings.Contains(err.Error(), tc.token) {
					t.Fatal("config error contains the import token")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if server.HTTPImportToken.Reveal() != tc.token {
				t.Fatal("unexpected HTTP import token")
			}
		})
	}
}

func TestServerOIDCDependsOnAuthSetting(t *testing.T) {
	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_CLICKHOUSE_DSN": "clickhouse://db.example.test:9000/cargowatch",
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
