package main

import (
	"context"
	"errors"

	"go.uber.org/zap"

	"cargowatch/internal/config"
	"cargowatch/internal/ingest/kafka"
	"cargowatch/internal/ingest/nats"
	ingestservice "cargowatch/internal/ingest/service"
)

type consumer interface {
	Check(context.Context) error
	Run(context.Context, func(context.Context, ingestservice.AcceptedBatch) error, *zap.Logger) error
}

type brokerConnection struct {
	publisher ingestservice.Broker
	consumer  consumer
	close     func()
}

func openBroker(ctx context.Context, cfg config.Broker, logger *zap.Logger) (brokerConnection, error) {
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
		broker, err := kafka.Open(startup, connection)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := kafka.OpenConsumer(startup, connection, cfg.KafkaConsumer)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}
		return brokerConnection{publisher: broker, consumer: consumer, close: func() {
			consumer.Close()
			broker.Close()
		}}, nil
	default:
		return brokerConnection{}, errors.New("unsupported broker type")
	}
}
