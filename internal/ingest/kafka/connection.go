package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"cargowatch/internal/secret"
)

type SASLMechanism string

const (
	Plain    SASLMechanism = "PLAIN"
	SCRAM256 SASLMechanism = "SCRAM-SHA-256"
	SCRAM512 SASLMechanism = "SCRAM-SHA-512"
)

type ConnectionConfig struct {
	Addresses     []string
	Namespace     string
	TLSEnabled    bool
	CAFile        string
	SASLMechanism SASLMechanism
	Username      secret.Secret
	Password      secret.Secret
}

func (c ConnectionConfig) Validate() error {
	switch c.SASLMechanism {
	case "":
		if !c.Username.IsEmpty() || !c.Password.IsEmpty() {
			return errors.New("Kafka SASL credentials require CARGOWATCH_KAFKA_SASL_MECHANISM")
		}
	case Plain, SCRAM256, SCRAM512:
		if !c.TLSEnabled {
			return errors.New("Kafka SASL requires CARGOWATCH_KAFKA_TLS_ENABLED=true")
		}
		if c.Username.IsEmpty() || c.Password.IsEmpty() {
			return errors.New("Kafka SASL requires CARGOWATCH_KAFKA_SASL_USERNAME and CARGOWATCH_KAFKA_SASL_PASSWORD")
		}
	default:
		return errors.New("CARGOWATCH_KAFKA_SASL_MECHANISM must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512")
	}
	if c.CAFile != "" && !c.TLSEnabled {
		return errors.New("CARGOWATCH_KAFKA_TLS_CA_FILE requires CARGOWATCH_KAFKA_TLS_ENABLED=true")
	}
	return nil
}

// Connection holds the dial and authentication options shared by all Kafka clients.
type Connection struct {
	options []kgo.Opt
	topics  topicNames
}

func PrepareConnection(config ConnectionConfig) (Connection, error) {
	if err := config.Validate(); err != nil {
		return Connection{}, err
	}

	options := []kgo.Opt{kgo.SeedBrokers(slices.Clone(config.Addresses)...)}
	if config.TLSEnabled {
		var roots *x509.CertPool
		if config.CAFile != "" {
			pem, err := os.ReadFile(config.CAFile)
			if err != nil {
				return Connection{}, fmt.Errorf("read CARGOWATCH_KAFKA_TLS_CA_FILE: %w", secret.RedactError(err))
			}
			roots = x509.NewCertPool()
			if !roots.AppendCertsFromPEM(pem) {
				return Connection{}, errors.New("CARGOWATCH_KAFKA_TLS_CA_FILE contains no PEM certificates")
			}
		}
		// franz-go verifies the hostname of each advertised broker when dialing it.
		options = append(options, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}))
	}

	switch config.SASLMechanism {
	case Plain:
		auth := func(context.Context) (plain.Auth, error) {
			return plain.Auth{User: config.Username.Reveal(), Pass: config.Password.Reveal()}, nil
		}
		options = append(options, kgo.SASL(plain.Plain(auth)))
	case SCRAM256, SCRAM512:
		auth := func(context.Context) (scram.Auth, error) {
			return scram.Auth{User: config.Username.Reveal(), Pass: config.Password.Reveal()}, nil
		}
		mechanism := scram.Sha256(auth)
		if config.SASLMechanism == SCRAM512 {
			mechanism = scram.Sha512(auth)
		}
		options = append(options, kgo.SASL(mechanism))
	}
	topics := topicNames{ingest: ingestTopic, quarantine: quarantineTopic, group: group}
	if config.Namespace != "" {
		topics.ingest += "." + config.Namespace
		topics.quarantine += "." + config.Namespace
		topics.group += "." + config.Namespace
	}
	return Connection{options: options, topics: topics}, nil
}

func (c Connection) newClient(options ...kgo.Opt) (*kgo.Client, error) {
	client, err := kgo.NewClient(append(slices.Clone(c.options), options...)...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", safeKafkaError(err))
	}
	return client, nil
}

func safeKafkaError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return errors.New("Kafka TLS certificate verification failed")
	}
	if protocolErr, ok := errors.AsType[*kerr.Error](err); ok {
		// The protocol code is sufficient. The broker may include credentials in its error text.
		if stable := kerr.ErrorForCode(protocolErr.Code); stable != nil {
			return stable
		}
	}
	return secret.RedactError(err)
}
