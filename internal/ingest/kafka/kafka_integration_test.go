//go:build integration

package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"testing"
	"time"
	"uuid"

	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"cargowatch/internal/ingest/service"
)

func TestKafkaDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	address := startKafka(t, ctx)
	broker, err := Open(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)

	batch := service.AcceptedBatch{
		ClusterID: uuid.New(),
		Batch: service.Batch{
			ID:      service.BatchID(uuid.New()),
			Source:  service.Audit,
			Payload: []byte("test payload"),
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
	marker.Batch.ID = service.BatchID(uuid.New())
	if _, err := broker.Publish(ctx, marker); err != nil {
		t.Fatal(err)
	}

	consumer, err := OpenConsumer(ctx, address)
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
	err = consumer.Run(runCtx, func(_ context.Context, received service.AcceptedBatch) error {
		if reflect.DeepEqual(received, marker) {
			stop()
			return context.Canceled
		}
		if !reflect.DeepEqual(received, batch) {
			stop()
			t.Errorf("unexpected batch: %+v", received)
			return context.Canceled
		}
		attempts++
		if attempts == 1 {
			return errors.New("temporary processor error")
		}
		return nil
	}, zap.NewNop())
	consumer.Close()
	if err != nil || attempts != 2 || ctx.Err() != nil {
		t.Fatalf("consume: attempts=%d, err=%v, context=%v", attempts, err, ctx.Err())
	}

	resumed, err := OpenConsumer(ctx, address)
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
	container, err := testcontainers.Run(ctx, "docker.io/apache/kafka:4.1.1",
		testcontainers.WithExposedPorts("9092/tcp"),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                          "1",
			"KAFKA_PROCESS_ROLES":                    "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":        "CONTROLLER",
			"KAFKA_LISTENERS":                        "PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:29092",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":   "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
		}),
		testcontainers.WithEntrypoint("/bin/bash", "-ec", `
			while [ ! -s /tmp/advertised-listeners ]; do sleep 0.1; done
			export KAFKA_ADVERTISED_LISTENERS="$(cat /tmp/advertised-listeners)"
			exec /etc/kafka/docker/run
		`),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "9092/tcp")
	if err != nil {
		t.Fatal(err)
	}
	address := net.JoinHostPort(host, port.Port())
	if err := container.CopyToContainer(ctx, []byte("PLAINTEXT://"+address+",INTERNAL://localhost:29092"), "/tmp/advertised-listeners", 0o644); err != nil {
		t.Fatal(err)
	}

	exit, output, err := container.Exec(ctx, []string{"bash", "-ec", `
		timeout 45s bash -c 'until /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list >/dev/null 2>&1; do sleep 1; done'
		for topic in cargowatch.ingest.v1 cargowatch.ingest.quarantine.v1; do
			/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --topic "$topic" --partitions 1 --replication-factor 1
		done
	`})
	if err != nil {
		t.Fatal(err)
	}
	if exit != 0 {
		details, _ := io.ReadAll(output)
		t.Fatalf("create topics: exit=%d, output=%s", exit, details)
	}
	return address
}
