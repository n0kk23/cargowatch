package config

import (
	"cmp"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/ingest/kafka"
	"cargowatch/internal/ingest/nats"
)

type BrokerType string

const (
	NATS  BrokerType = "nats"
	Kafka BrokerType = "kafka"

	defaultKafkaStartupTimeout  = 15 * time.Second
	defaultKafkaRequestTimeout  = 5 * time.Second
	defaultKafkaDuplicateWindow = 2 * time.Minute
	defaultKafkaCleanupInterval = time.Minute
)

var errBrokerType = errors.New("choose a broker: set CARGOWATCH_BROKER_TYPE to nats or kafka")

type brokerEnv struct {
	URL                      envSecret        `env:"CARGOWATCH_BROKER_URL,required,notEmpty"`
	Namespace                string           `env:"CARGOWATCH_BROKER_NAMESPACE"`
	CredentialsPath          envSecret        `env:"CARGOWATCH_BROKER_CREDENTIALS"`
	StreamMaxBytes           *int64           `env:"CARGOWATCH_BROKER_STREAM_MAX_BYTES"`
	ConsumerAckWait          positiveDuration `env:"CARGOWATCH_BROKER_CONSUMER_ACK_WAIT"`
	DuplicateWindow          positiveDuration `env:"CARGOWATCH_BROKER_DUPLICATE_WINDOW"`
	ConnectTimeout           positiveDuration `env:"CARGOWATCH_BROKER_CONNECT_TIMEOUT"`
	RequestTimeout           positiveDuration `env:"CARGOWATCH_BROKER_REQUEST_TIMEOUT"`
	MaxReconnects            *int             `env:"CARGOWATCH_BROKER_MAX_RECONNECTS"`
	RetryDelay               positiveDuration `env:"CARGOWATCH_BROKER_RETRY_DELAY"`
	KafkaRecordTimeout       positiveDuration `env:"CARGOWATCH_KAFKA_RECORD_TIMEOUT"`
	KafkaIngestRetention     positiveDuration `env:"CARGOWATCH_KAFKA_INGEST_RETENTION"`
	KafkaQuarantineRetention positiveDuration `env:"CARGOWATCH_KAFKA_QUARANTINE_RETENTION"`
	KafkaCleanupInterval     positiveDuration `env:"CARGOWATCH_KAFKA_RECEIPT_CLEANUP_INTERVAL"`
	KafkaTLSEnabled          bool             `env:"CARGOWATCH_KAFKA_TLS_ENABLED"`
	KafkaTLSCAFile           string           `env:"CARGOWATCH_KAFKA_TLS_CA_FILE"`
	KafkaSASLMechanism       string           `env:"CARGOWATCH_KAFKA_SASL_MECHANISM"`
	KafkaSASLUsername        envSecret        `env:"CARGOWATCH_KAFKA_SASL_USERNAME"`
	KafkaSASLPassword        envSecret        `env:"CARGOWATCH_KAFKA_SASL_PASSWORD"`
}

type Broker struct {
	Type                 BrokerType
	NATS                 nats.Config
	Kafka                kafka.ConnectionConfig
	KafkaConsumer        kafka.ConsumerConfig
	KafkaTopics          kafka.TopicsConfig
	KafkaStartupTimeout  time.Duration
	KafkaRequestTimeout  time.Duration
	KafkaDuplicateWindow time.Duration
	KafkaCleanupInterval time.Duration
}

func loadBrokerType() (BrokerType, error) {
	kind := BrokerType(os.Getenv("CARGOWATCH_BROKER_TYPE"))
	switch kind {
	case NATS, Kafka:
		return kind, nil
	default:
		return "", errBrokerType
	}
}

func (cfg brokerEnv) config(kind BrokerType) (Broker, error) {
	if cfg.Namespace != "" && len(validation.IsDNS1123Label(cfg.Namespace)) != 0 {
		return Broker{}, errors.New("CARGOWATCH_BROKER_NAMESPACE must be a DNS label")
	}
	switch kind {
	case NATS:
		options, err := cfg.natsConfig()
		if err != nil {
			return Broker{}, err
		}
		return Broker{Type: NATS, NATS: options}, nil
	case Kafka:
		addresses, err := kafkaAddresses(cfg.URL.Reveal())
		if err != nil {
			return Broker{}, err
		}
		connection := kafka.ConnectionConfig{
			Addresses:     addresses,
			Namespace:     cfg.Namespace,
			TLSEnabled:    cfg.KafkaTLSEnabled,
			CAFile:        cfg.KafkaTLSCAFile,
			SASLMechanism: kafka.SASLMechanism(cfg.KafkaSASLMechanism),
			Username:      cfg.KafkaSASLUsername.Secret,
			Password:      cfg.KafkaSASLPassword.Secret,
		}
		if err := connection.Validate(); err != nil {
			return Broker{}, err
		}
		topics := kafka.TopicsConfig{
			IngestRetention:     time.Duration(cfg.KafkaIngestRetention),
			QuarantineRetention: time.Duration(cfg.KafkaQuarantineRetention),
		}
		if err := topics.Validate(); err != nil {
			return Broker{}, err
		}
		return Broker{
			Type:  Kafka,
			Kafka: connection,
			KafkaConsumer: kafka.ConsumerConfig{
				RetryDelay:    time.Duration(cfg.RetryDelay),
				RecordTimeout: time.Duration(cfg.KafkaRecordTimeout),
			},
			KafkaTopics:          topics,
			KafkaStartupTimeout:  cmp.Or(time.Duration(cfg.ConnectTimeout), defaultKafkaStartupTimeout),
			KafkaRequestTimeout:  cmp.Or(time.Duration(cfg.RequestTimeout), defaultKafkaRequestTimeout),
			KafkaDuplicateWindow: cmp.Or(time.Duration(cfg.DuplicateWindow), defaultKafkaDuplicateWindow),
			KafkaCleanupInterval: cmp.Or(time.Duration(cfg.KafkaCleanupInterval), defaultKafkaCleanupInterval),
		}, nil
	default:
		return Broker{}, errBrokerType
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
			return nil, errors.New("CARGOWATCH_BROKER_URL must contain only host and port for Kafka")
		}
		addresses[index] = parsed.Host
	}
	return addresses, nil
}

func (cfg brokerEnv) natsConfig() (nats.Config, error) {
	var streamMaxBytes int64
	if cfg.StreamMaxBytes != nil {
		streamMaxBytes = *cfg.StreamMaxBytes
		if streamMaxBytes <= 0 {
			return nats.Config{}, errors.New("CARGOWATCH_BROKER_STREAM_MAX_BYTES must be positive")
		}
	}

	options := nats.Config{
		URL:             cfg.URL.Secret,
		Namespace:       cfg.Namespace,
		CredentialsPath: cfg.CredentialsPath.Secret,
		StreamMaxBytes:  streamMaxBytes,
		ConsumerAckWait: time.Duration(cfg.ConsumerAckWait),
		DuplicateWindow: time.Duration(cfg.DuplicateWindow),
		ConnectTimeout:  time.Duration(cfg.ConnectTimeout),
		RequestTimeout:  time.Duration(cfg.RequestTimeout),
		MaxReconnects:   cfg.MaxReconnects,
		RetryDelay:      time.Duration(cfg.RetryDelay),
	}
	if err := options.Validate(); err != nil {
		return nats.Config{}, err
	}
	return options, nil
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
