//go:build integration

package ingest

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap"

	"cargowatch/internal/ingest/nats"
	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
	"cargowatch/internal/testpayload"
)

func TestJetStreamRedeliversUnacknowledgedBatchToPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	endpoint := containerEndpoint(t, ctx, "docker.io/library/nats:2.12-alpine", "4222/tcp",
		testcontainers.WithCmd("-js"),
		testcontainers.WithWaitStrategy(wait.ForLog("Server is ready")))
	logger := zap.NewNop()
	const ackWait = 300 * time.Millisecond // time without acknowledgment before redelivery
	config := nats.Config{URL: secret.New("nats://" + endpoint), ConsumerAckWait: ackWait}
	first, err := nats.Open(ctx, config, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	firstConsumer, err := first.OpenConsumer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := nats.Open(ctx, config, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	secondConsumer, err := second.OpenConsumer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	input := service.AcceptedBatch{
		ClusterID: uuid.MustParse("00000000-0000-0000-0000-000000000901"),
		Batch: service.Batch{
			ID:      service.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000902")),
			Source:  service.Audit,
			Payload: []byte(testpayload.Audit(t)),
		},
	}
	if duplicate, err := first.Publish(ctx, input); err != nil || duplicate {
		t.Fatalf("publish original: duplicate=%t, err=%v", duplicate, err)
	}
	if duplicate, err := second.Publish(ctx, input); err != nil || !duplicate {
		t.Fatalf("publish retry: duplicate=%t, err=%v", duplicate, err)
	}

	started := make(chan service.BatchID, 1)
	firstDone := make(chan error, 1)
	firstCtx, stopFirst := context.WithCancel(ctx)
	defer stopFirst()
	go func() {
		firstDone <- firstConsumer.Run(firstCtx, func(ctx context.Context, batch service.AcceptedBatch) error {
			started <- batch.Batch.ID
			<-ctx.Done()
			return ctx.Err()
		}, logger)
	}()
	select {
	case id := <-started:
		if id != input.Batch.ID {
			t.Fatalf("first delivery = %v, want %v", id, input.Batch.ID)
		}
	case err := <-firstDone:
		t.Fatalf("first consumer exited before delivery: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stopFirst()
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	first.Close()

	delivered := make(chan service.BatchID, 1)
	secondDone := make(chan error, 1)
	secondCtx, stopSecond := context.WithCancel(ctx)
	defer stopSecond()
	go func() {
		secondDone <- secondConsumer.Run(secondCtx, func(_ context.Context, batch service.AcceptedBatch) error {
			delivered <- batch.Batch.ID
			return nil
		}, logger)
	}()
	select {
	case id := <-delivered:
		if id != input.Batch.ID {
			t.Fatalf("redelivery = %v, want %v", id, input.Batch.ID)
		}
	case err := <-secondDone:
		t.Fatalf("second consumer exited before redelivery: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	const lagPollInterval = 20 * time.Millisecond
	ticker := time.NewTicker(lagPollInterval)
	defer ticker.Stop()
	for {
		lag, err := secondConsumer.Lag(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if lag == 0 {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("unacknowledged messages remaining: %g", lag)
		}
	}
	stopSecond()
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
}
