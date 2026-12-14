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
	conn *kgo.Client
}

func Open(ctx context.Context, connection Connection) (*Broker, error) {
	conn, err := connection.newClient(kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return nil, err
	}

	if err := prepareTopics(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}

	return &Broker{conn: conn}, nil
}

func (b *Broker) Close() { b.conn.Close() }

func (b *Broker) Publish(ctx context.Context, batch service.AcceptedBatch) (bool, error) {
	payload, err := proto.Marshal(wire.EncodeAcceptedBatch(batch))
	if err != nil {
		return false, fmt.Errorf("failed to encode batch to proto: %w", err)
	}

	record := &kgo.Record{
		Topic: ingestTopic,
		Key:   []byte(batch.ClusterID.String()),
		Value: payload,
	}

	if err := b.conn.ProduceSync(ctx, record).FirstErr(); err != nil {
		return false, fmt.Errorf("publish to Kafka: %w", safeKafkaError(err))
	}

	return false, nil
}
