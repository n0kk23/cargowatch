package config

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"

	"cargowatch/internal/ingest/kafka"
)

func TestBrokerEnvDistinguishesUnsetFromZeroReconnects(t *testing.T) {
	const (
		brokerURL   = "nats://broker.example.test:4222"
		reconnects  = "CARGOWATCH_BROKER_MAX_RECONNECTS"
		ackWait     = "CARGOWATCH_BROKER_CONSUMER_ACK_WAIT"
		requestWait = 8 * time.Second
	)
	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_BROKER_URL":             brokerURL,
		"CARGOWATCH_BROKER_REQUEST_TIMEOUT": requestWait.String(),
		ackWait:                             "",
	}}
	for _, test := range []struct {
		name string
		raw  string
		want *int
	}{
		{name: "omitted"},
		{name: "disabled", raw: "0", want: new(0)},
		{name: "unlimited", raw: "-1", want: new(-1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			options.Environment[reconnects] = test.raw
			settings, err := parseEnv[brokerEnv](options)
			if err != nil {
				t.Fatal(err)
			}
			broker, err := settings.config(NATS)
			if err != nil {
				t.Fatal(err)
			}
			config := broker.NATS
			if broker.Type != NATS || config.URL.Reveal() != brokerURL || config.RequestTimeout != requestWait ||
				config.ConsumerAckWait != 0 || config.StreamMaxBytes != 0 {
				t.Fatal("broker settings did not preserve the optional overrides")
			}
			if (config.MaxReconnects == nil) != (test.want == nil) ||
				test.want != nil && *config.MaxReconnects != *test.want {
				t.Fatal("reconnect setting lost the distinction between omitted and explicit values")
			}
		})
	}
}

func TestBrokerEnvSelectsKafkaWithMultipleBootstrapAddresses(t *testing.T) {
	settings, err := parseEnv[brokerEnv](env.Options{Environment: map[string]string{
		"CARGOWATCH_BROKER_URL": "kafka://broker-a.example.test:9092, broker-b.example.test:9092",
	}})
	if err != nil {
		t.Fatal(err)
	}
	broker, err := settings.config(Kafka)
	if err != nil {
		t.Fatal(err)
	}
	if broker.Type != Kafka {
		t.Fatalf("broker type = %q, want Kafka", broker.Type)
	}

	addresses := broker.Kafka.Addresses
	if !slices.Equal(addresses, []string{"broker-a.example.test:9092", "broker-b.example.test:9092"}) {
		t.Fatalf("unexpected Kafka bootstrap addresses: %v", addresses)
	}
}

func TestKafkaSecurityEnv(t *testing.T) {
	const username, password = "kafka-probe", "probe-password"
	options := env.Options{Environment: map[string]string{
		"CARGOWATCH_BROKER_URL":           "broker.example.test:9093",
		"CARGOWATCH_KAFKA_TLS_ENABLED":    "true",
		"CARGOWATCH_KAFKA_TLS_CA_FILE":    "/etc/kafka/ca.pem",
		"CARGOWATCH_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
		"CARGOWATCH_KAFKA_SASL_USERNAME":  username,
		"CARGOWATCH_KAFKA_SASL_PASSWORD":  password,
	}}
	settings, err := parseEnv[brokerEnv](options)
	if err != nil {
		t.Fatal(err)
	}
	broker, err := settings.config(Kafka)
	if err != nil {
		t.Fatal(err)
	}
	config := broker.Kafka
	if !config.TLSEnabled || config.CAFile != options.Environment["CARGOWATCH_KAFKA_TLS_CA_FILE"] ||
		config.SASLMechanism != kafka.SCRAM512 || config.Username.Reveal() != username || config.Password.Reveal() != password {
		t.Fatal("Kafka TLS and SASL options were lost during environment loading")
	}

	settings.KafkaTLSEnabled = false
	if _, err := settings.config(Kafka); err == nil || !strings.Contains(err.Error(), "CARGOWATCH_KAFKA_TLS_ENABLED") {
		t.Fatalf("expected SASL without TLS to be rejected, got %v", err)
	}
	settings.KafkaTLSEnabled = true
	settings.KafkaSASLPassword = envSecret{}
	if _, err := settings.config(Kafka); err == nil || !strings.Contains(err.Error(), "CARGOWATCH_KAFKA_SASL_PASSWORD") {
		t.Fatalf("expected incomplete SASL credentials to be rejected, got %v", err)
	}
}

func TestReadEnvRedactsInvalidValue(t *testing.T) {
	const (
		name  = "CARGOWATCH_TEST_DURATION"
		value = "private-value"
	)
	t.Setenv(name, value)
	_, err := readEnv[struct {
		Duration time.Duration `env:"CARGOWATCH_TEST_DURATION"`
	}]()
	if err == nil || !strings.Contains(err.Error(), "Duration") || strings.Contains(err.Error(), value) {
		t.Fatal("expected a configuration diagnostic without the environment value")
	}
}
