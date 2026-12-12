package main

import (
	"errors"
	"time"

	"cargowatch/internal/ingest/nats"
)

type brokerEnv struct {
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
