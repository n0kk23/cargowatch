//go:build integration

package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/moby/moby/client"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap"

	"cargowatch/internal/httpapi"
	"cargowatch/internal/ingest/nats"
	"cargowatch/internal/secret"
)

func TestJetStreamReadiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	container, err := testcontainers.Run(ctx, "docker.io/library/nats:2.12-alpine",
		testcontainers.WithCmd("-js"),
		testcontainers.WithExposedPorts("4222/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("4222/tcp")),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	url, err := container.PortEndpoint(ctx, "4222/tcp", "nats")
	if err != nil {
		t.Fatal(err)
	}
	broker, err := nats.Open(ctx, nats.Config{URL: secret.New(url)}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	consumer, err := broker.OpenConsumer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	probes := httpapi.New(httpapi.Config{
		CheckReady:  func(context.Context) error { return nil },
		CheckBroker: consumer.Check,
	})
	status := func(path string) int {
		response := httptest.NewRecorder()
		probes.ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		return response.Code
	}
	if got := status("/readyz"); got != http.StatusOK {
		t.Fatalf("initial readiness = %d, want 200", got)
	}

	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer docker.Close()

	containerID := container.GetContainerID()
	if _, err := docker.ContainerPause(ctx, containerID, client.ContainerPauseOptions{}); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = docker.ContainerUnpause(ctx, containerID, client.ContainerUnpauseOptions{}) }()

	if got := status("/readyz"); got != http.StatusServiceUnavailable {
		t.Fatalf("readiness during broker outage = %d, want 503", got)
	}
	if got := status("/healthz"); got != http.StatusOK {
		t.Fatalf("liveness during broker outage = %d, want 200", got)
	}

	if _, err := docker.ContainerUnpause(ctx, containerID, client.ContainerUnpauseOptions{}); err != nil {
		t.Fatal(err)
	}
	recoveryCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	poll(t, recoveryCtx, "broker readiness after reconnect", func() bool {
		return status("/readyz") == http.StatusOK
	})

	checkBrokerOverrides(t, ctx, url)
}

func checkBrokerOverrides(t *testing.T, ctx context.Context, url string) {
	t.Helper()

	const (
		streamMaxBytes  = 33_554_432       // bytes of queued telemetry for the test
		ackWait         = 45 * time.Second // time allowed to acknowledge a test batch
		duplicateWindow = time.Minute      // time to detect a repeated test batch
	)
	// An instance without overrides must be able to reopen the updated resources.
	brokerURL := secret.New(url)
	for _, config := range []nats.Config{
		{
			URL:             brokerURL,
			StreamMaxBytes:  streamMaxBytes,
			ConsumerAckWait: ackWait,
			DuplicateWindow: duplicateWindow,
		},
		{URL: brokerURL},
	} {
		broker, err := nats.Open(ctx, config, zap.NewNop())
		if err != nil {
			t.Fatal(err)
		}
		defer broker.Close()
		if _, err := broker.OpenConsumer(ctx); err != nil {
			t.Fatal(err)
		}
	}

	conn, err := natsgo.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Stream(ctx, "CARGOWATCH_INGEST_V1")
	if err != nil {
		t.Fatal(err)
	}
	if got := stream.CachedInfo().Config.MaxBytes; got != streamMaxBytes {
		t.Fatalf("stream MaxBytes = %d, want %d", got, streamMaxBytes)
	}
	if got := stream.CachedInfo().Config.Duplicates; got != duplicateWindow {
		t.Fatalf("stream Duplicates = %s, want %s", got, duplicateWindow)
	}
	consumer, err := stream.Consumer(ctx, "cargowatch_ingest")
	if err != nil {
		t.Fatal(err)
	}
	if got := consumer.CachedInfo().Config.AckWait; got != ackWait {
		t.Fatalf("consumer AckWait = %s, want %s", got, ackWait)
	}
}
