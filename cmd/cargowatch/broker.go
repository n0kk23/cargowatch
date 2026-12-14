package main

import (
	"context"
	"database/sql"
	"errors"

	"go.uber.org/zap"

	"cargowatch/internal/config"
	"cargowatch/internal/ingest/kafka"
	"cargowatch/internal/ingest/nats"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres"
)

type consumer interface {
	Check(context.Context) error
	Run(context.Context, func(context.Context, ingestservice.AcceptedBatch) error, *zap.Logger) error
}

type brokerConnection struct {
	publisher ingestservice.Broker
	consumer  consumer
	close     func()
	cleanup   func(context.Context) error
}

func openBroker(ctx context.Context, cfg config.Broker, db *sql.DB, logger *zap.Logger) (brokerConnection, error) {
	switch cfg.Type {
	case config.NATS:
		broker, err := nats.Open(ctx, cfg.NATS, logger)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := broker.OpenConsumer(ctx)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}
		return brokerConnection{publisher: broker, consumer: consumer, close: broker.Close}, nil
	case config.Kafka:
		connection, err := kafka.PrepareConnection(cfg.Kafka)
		if err != nil {
			return brokerConnection{}, err
		}

		startup, cancel := context.WithTimeout(ctx, cfg.KafkaStartupTimeout)
		defer cancel()
		store := postgres.NewKafkaBatchStore(db, cfg.KafkaDuplicateWindow, cfg.KafkaRequestTimeout)
		broker, err := kafka.Open(startup, connection, cfg.KafkaTopics, store)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := kafka.OpenConsumer(startup, connection, cfg.KafkaConsumer, store)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}
		return brokerConnection{
			publisher: broker,
			consumer:  consumer,
			close: func() {
				consumer.Close()
				broker.Close()
			},
			cleanup: func(ctx context.Context) error {
				return store.RunCleanup(ctx, cfg.KafkaCleanupInterval, cfg.KafkaRequestTimeout, logger)
			},
		}, nil
	default:
		return brokerConnection{}, errors.New("unsupported broker type")
	}
}
