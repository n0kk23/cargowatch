package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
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
			settings, err := env.ParseAsWithOptions[brokerEnv](options)
			if err != nil {
				t.Fatal(err)
			}
			config, err := settings.brokerConfig()
			if err != nil {
				t.Fatal(err)
			}
			if settings.Type != natsBrokerType || config.URL.Reveal() != brokerURL || config.RequestTimeout != requestWait ||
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
	settings, err := env.ParseAsWithOptions[brokerEnv](env.Options{Environment: map[string]string{
		"CARGOWATCH_BROKER_TYPE": "kafka",
		"CARGOWATCH_BROKER_URL":  "kafka://broker-a.example.test:9092, broker-b.example.test:9092",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if settings.Type != kafkaBrokerType {
		t.Fatalf("broker type = %q, want Kafka", settings.Type)
	}

	addresses, err := kafkaAddresses(settings.URL.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(addresses, []string{"broker-a.example.test:9092", "broker-b.example.test:9092"}) {
		t.Fatalf("unexpected Kafka bootstrap addresses: %v", addresses)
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
