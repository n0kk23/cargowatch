package main

import (
	"cmp"
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"go.uber.org/zap"

	"cargowatch/internal/ingest/kafka"
	"cargowatch/internal/ingest/nats"
	ingestservice "cargowatch/internal/ingest/service"
)

type brokerType string

const (
	natsBrokerType  brokerType = "nats"
	kafkaBrokerType brokerType = "kafka"

	defaultKafkaStartupTimeout = 15 * time.Second
)

type brokerEnv struct {
	Type            brokerType       `env:"CARGOWATCH_BROKER_TYPE" envDefault:"nats"`
	URL             envSecret        `env:"CARGOWATCH_BROKER_URL,required,notEmpty"`
	CredentialsPath envSecret        `env:"CARGOWATCH_BROKER_CREDENTIALS"`
	StreamMaxBytes  *int64           `env:"CARGOWATCH_BROKER_STREAM_MAX_BYTES"`
	ConsumerAckWait positiveDuration `env:"CARGOWATCH_BROKER_CONSUMER_ACK_WAIT"`
	DuplicateWindow positiveDuration `env:"CARGOWATCH_BROKER_DUPLICATE_WINDOW"`
	ConnectTimeout  positiveDuration `env:"CARGOWATCH_BROKER_CONNECT_TIMEOUT"`
	RequestTimeout  positiveDuration `env:"CARGOWATCH_BROKER_REQUEST_TIMEOUT"`
	MaxReconnects   *int             `env:"CARGOWATCH_BROKER_MAX_RECONNECTS"`
	RetryDelay      positiveDuration `env:"CARGOWATCH_BROKER_RETRY_DELAY"`
}

type consumer interface {
	Check(context.Context) error
	Run(context.Context, func(context.Context, ingestservice.AcceptedBatch) error, *zap.Logger) error
}

type brokerConnection struct {
	publisher ingestservice.Broker
	consumer  consumer
	close     func()
}

func openBroker(ctx context.Context, cfg brokerEnv, logger *zap.Logger) (brokerConnection, error) {
	switch cfg.Type {
	case natsBrokerType:
		config, err := cfg.brokerConfig()
		if err != nil {
			return brokerConnection{}, err
		}
		broker, err := nats.Open(ctx, config, logger)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := broker.OpenConsumer(ctx)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}
		return brokerConnection{publisher: broker, consumer: consumer, close: broker.Close}, nil
	case kafkaBrokerType:
		addresses, err := kafkaAddresses(cfg.URL.Reveal())
		if err != nil {
			return brokerConnection{}, err
		}

		startup, cancel := context.WithTimeout(ctx, cmp.Or(time.Duration(cfg.ConnectTimeout), defaultKafkaStartupTimeout))
		defer cancel()
		broker, err := kafka.Open(startup, addresses...)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := kafka.OpenConsumer(startup, addresses...)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}
		return brokerConnection{publisher: broker, consumer: consumer, close: func() {
			consumer.Close()
			broker.Close()
		}}, nil
	default:
		return brokerConnection{}, errors.New("CARGOWATCH_BROKER_TYPE must be nats or kafka")
	}
}

func kafkaAddresses(value string) ([]string, error) {
	addresses := strings.Split(value, ",")
	for index, address := range addresses {
		address = strings.TrimSpace(address)
		if !strings.Contains(address, "://") {
			address = "kafka://" + address
		}
		parsed, err := url.Parse(address)
		if err != nil || parsed.Scheme != "kafka" || parsed.Hostname() == "" {
			return nil, errors.New("invalid Kafka bootstrap address in CARGOWATCH_BROKER_URL")
		}
		if parsed.User != nil || parsed.Path != "" || parsed.ForceQuery || parsed.RawQuery != "" || parsed.Fragment != "" {
			return nil, errors.New("Kafka bootstrap address must contain only host and port")
		}
		addresses[index] = parsed.Host
	}
	return addresses, nil
}

func (cfg brokerEnv) brokerConfig() (nats.Config, error) {
	var streamMaxBytes int64
	if cfg.StreamMaxBytes != nil {
		streamMaxBytes = *cfg.StreamMaxBytes
		if streamMaxBytes <= 0 {
			return nats.Config{}, errors.New("CARGOWATCH_BROKER_STREAM_MAX_BYTES must be positive")
		}
	}

	return nats.Config{
		URL:             cfg.URL.Secret,
		CredentialsPath: cfg.CredentialsPath.Secret,
		StreamMaxBytes:  streamMaxBytes,
		ConsumerAckWait: time.Duration(cfg.ConsumerAckWait),
		DuplicateWindow: time.Duration(cfg.DuplicateWindow),
		ConnectTimeout:  time.Duration(cfg.ConnectTimeout),
		RequestTimeout:  time.Duration(cfg.RequestTimeout),
		MaxReconnects:   cfg.MaxReconnects,
		RetryDelay:      time.Duration(cfg.RetryDelay),
	}, nil
}

// A zero field signals an omitted override. An explicitly entered duration must be positive.
type positiveDuration time.Duration

func (value *positiveDuration) UnmarshalText(text []byte) error {
	duration, err := time.ParseDuration(string(text))
	if err != nil || duration <= 0 {
		return errors.New("duration must be positive")
	}
	*value = positiveDuration(duration)
	return nil
}
