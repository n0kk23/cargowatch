package main

import (
	"context"
	"errors"

	"go.uber.org/zap"

	"cargowatch/internal/config"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/ingest/kafka"
	"cargowatch/internal/ingest/nats"
	ingestservice "cargowatch/internal/ingest/service"
)

type consumer interface {
	Run(context.Context, func(context.Context, ingestservice.AcceptedBatch) error, *zap.Logger) error
	Lag(context.Context) (float64, error)
}

type brokerConnection struct {
	publisher ingestservice.Broker
	consumer  consumer
	close     func()
	check     func(context.Context) error
}

func openBroker(ctx context.Context, cfg config.Broker, db *eventstore.ClickHouse, observer ingestservice.DeliveryObserver, logger *zap.Logger) (brokerConnection, error) {
	switch cfg.Type {
	case config.NATS:
		cfg.NATS.Observer = observer
		broker, err := nats.Open(ctx, cfg.NATS, logger)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := broker.OpenConsumer(ctx)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}
		return brokerConnection{
			publisher: broker,
			consumer:  consumer,
			close:     broker.Close,
			check:     consumer.Check,
		}, nil
	case config.Kafka:
		cfg.KafkaConsumer.Observer = observer
		connection, err := kafka.PrepareConnection(cfg.Kafka)
		if err != nil {
			return brokerConnection{}, err
		}

		startup, cancel := context.WithTimeout(ctx, cfg.KafkaStartupTimeout)
		defer cancel()
		store := eventstore.NewKafkaBatchStore(db, cfg.KafkaDuplicateWindow, cfg.KafkaRequestTimeout)
		broker, err := kafka.Open(startup, connection, cfg.KafkaTopics, store)
		if err != nil {
			return brokerConnection{}, err
		}

		consumer, err := kafka.OpenConsumer(startup, connection, cfg.KafkaConsumer, store)
		if err != nil {
			broker.Close()
			return brokerConnection{}, err
		}

		closeConn := func() {
			consumer.Close()
			broker.Close()
		}

		check := func(ctx context.Context) error {
			if err := store.Check(ctx); err != nil {
				return err
			}
			return consumer.Check(ctx)
		}

		return brokerConnection{
			publisher: broker,
			consumer:  consumer,
			close:     closeConn,
			check:     check,
		}, nil
	default:
		return brokerConnection{}, errors.New("unsupported broker type")
	}
}
