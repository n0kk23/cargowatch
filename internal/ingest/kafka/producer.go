package kafka

import (
	"cargowatch/internal/ingest/service"
	"cargowatch/internal/ingest/wire"
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

const (
	ingestTopic = "cargowatch.ingest.v1"
)

type Broker struct {
	conn *kgo.Client
}

func Open(ctx context.Context, addr ...string) (*Broker, error) {
	conn, err := kgo.NewClient(
		kgo.SeedBrokers(addr...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka conn: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to ping kafka conn: %w", err)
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
		return false, fmt.Errorf("failed to publish to kafka: %w", err)
	}

	return false, nil
}
