package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/ingest/wire"
)

type Broker struct {
	conn  *kgo.Client
	store BatchStore
	topic string
}

type BatchStore interface {
	PublishWithReceipt(context.Context, service.AcceptedBatch, func(context.Context) error) (bool, error)
	ProcessWithReceipt(context.Context, service.AcceptedBatch, func(context.Context) error) error
}

func Open(ctx context.Context, connection Connection, topics TopicsConfig, store BatchStore) (*Broker, error) {
	if err := topics.Validate(); err != nil {
		return nil, err
	}
	conn, err := connection.newClient(kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return nil, err
	}

	if err := prepareTopics(ctx, conn, connection.topics, topics); err != nil {
		conn.Close()
		return nil, err
	}

	return &Broker{conn: conn, store: store, topic: connection.topics.ingest}, nil
}

func (b *Broker) Close() { b.conn.Close() }

func (b *Broker) Publish(ctx context.Context, batch service.AcceptedBatch) (bool, error) {
	if b.store != nil {
		return b.store.PublishWithReceipt(ctx, batch, func(attempt context.Context) error { return b.publish(attempt, batch) })
	}
	return false, b.publish(ctx, batch)
}

func (b *Broker) publish(ctx context.Context, batch service.AcceptedBatch) error {
	payload, err := proto.Marshal(wire.EncodeAcceptedBatch(batch))
	if err != nil {
		return fmt.Errorf("failed to encode batch to proto: %w", err)
	}

	record := &kgo.Record{
		Topic: b.topic,
		Key:   []byte(batch.ClusterID.String()),
		Value: payload,
	}

	if err := b.conn.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish to Kafka: %w", safeKafkaError(err))
	}

	return nil
}
