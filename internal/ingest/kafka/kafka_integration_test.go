//go:build integration

package kafka

import (
	"bytes"
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/testcontainers/testcontainers-go"
	testkafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/testpayload"
)

const (
	kafkaTestImage   = "docker.io/confluentinc/confluent-local:8.1.1"
	kafkaTestTimeout = 90 * time.Second
)

func TestKafkaDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), kafkaTestTimeout)
	defer cancel()
	address := startKafka(t, ctx)
	connection, err := PrepareConnection(ConnectionConfig{Addresses: []string{address}})
	if err != nil {
		t.Fatal(err)
	}
	broker, err := Open(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)

	batch := service.AcceptedBatch{
		ClusterID: uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		Batch: service.Batch{
			ID:      service.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000002")),
			Source:  service.Audit,
			Payload: []byte(testpayload.Audit(t)),
		},
	}
	if duplicate, err := broker.Publish(ctx, batch); err != nil || duplicate {
		t.Fatalf("publish: duplicate=%t, err=%v", duplicate, err)
	}
	invalid := []byte{0xff}
	if err := broker.conn.ProduceSync(ctx, &kgo.Record{Topic: ingestTopic, Value: invalid}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	// A marker immediately after the malformed record proves consumption advanced
	// past quarantine and lets the next consumer verify the committed offset.
	marker := service.AcceptedBatch{ClusterID: batch.ClusterID, Batch: batch.Batch}
	marker.Batch.ID = service.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000003"))
	if _, err := broker.Publish(ctx, marker); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	reopened.Close()

	config := ConsumerConfig{RecordTimeout: time.Second}
	consumer, err := OpenConsumer(ctx, connection, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Check(ctx); err != nil {
		consumer.Close()
		t.Fatal(err)
	}
	attempts := 0
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	err = consumer.Run(runCtx, func(recordCtx context.Context, received service.AcceptedBatch) error {
		if received.Batch.ID == marker.Batch.ID {
			stop()
			return context.Canceled
		}
		if received.ClusterID != batch.ClusterID || received.Batch.ID != batch.Batch.ID ||
			received.Batch.Source != batch.Batch.Source || !bytes.Equal(received.Batch.Payload, batch.Batch.Payload) {
			stop()
			t.Errorf("unexpected batch: %+v", received)
			return context.Canceled
		}
		attempts++
		if attempts == 1 {
			<-recordCtx.Done()
			return recordCtx.Err()
		}
		return nil
	}, zap.NewNop())
	consumer.Close()
	if err != nil || attempts != 2 || ctx.Err() != nil {
		t.Fatalf("consume: attempts=%d, err=%v, context=%v", attempts, err, ctx.Err())
	}

	resumed, err := OpenConsumer(ctx, connection, config)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	fetches := resumed.conn.PollRecords(ctx, 1)
	resumed.conn.AllowRebalance()
	if err := fetches.Err(); err != nil {
		t.Fatal(err)
	}
	iter := fetches.RecordIter()
	if iter.Done() || iter.Next().Offset != 2 {
		t.Fatal("consumer did not resume at the uncommitted marker")
	}

	quarantine, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.ConsumeTopics(quarantineTopic))
	if err != nil {
		t.Fatal(err)
	}
	defer quarantine.Close()
	fetches = quarantine.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		t.Fatal(err)
	}
	iter = fetches.RecordIter()
	if iter.Done() {
		t.Fatal("expected a quarantined record")
	}
	rejected := iter.Next()
	if !bytes.Equal(rejected.Value, invalid) {
		t.Fatalf("quarantined payload = %x, want %x", rejected.Value, invalid)
	}
	for _, header := range rejected.Headers {
		if header.Key == "rejection-reason" && string(header.Value) == "invalidEnvelope" {
			return
		}
	}
	t.Fatalf("missing quarantine reason: %+v", rejected.Headers)
}

func startKafka(t *testing.T, ctx context.Context) string {
	t.Helper()
	// The Kafka module configures advertised listeners for the mapped host port
	// using the Confluent image. Confluent 8.1 is based on Apache Kafka 4.1.
	container, err := testkafka.Run(ctx, kafkaTestImage,
		testcontainers.WithEnv(map[string]string{
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
			"KAFKA_NUM_PARTITIONS":            "1",
		}),
	)
	if container != nil {
		testcontainers.CleanupContainer(t, container)
	}
	if err != nil {
		t.Fatal(err)
	}

	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(brokers) != 1 {
		t.Fatalf("got %d bootstrap brokers, want one", len(brokers))
	}
	return brokers[0]
}
