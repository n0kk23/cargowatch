//go:build integration

package clusterregistry

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap"
)

func TestPostgresClusterWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	container, err := testcontainers.Run(
		ctx,
		"docker.io/postgres:17",
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_DB":       "cargowatch",
			"POSTGRES_USER":     "cargowatch",
			"POSTGRES_PASSWORD": "integration-only",
		}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			wait.ForListeningPort("5432/tcp").SkipInternalCheck(),
		),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := container.Endpoint(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	dsn := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword("cargowatch", "integration-only"),
		Host:     endpoint,
		Path:     "/cargowatch",
		RawQuery: "sslmode=disable",
	}
	for range 2 {
		if err := Migrate(ctx, dsn.String()); err != nil {
			t.Fatal(err)
		}
	}

	registry, err := Open(dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	started := make(chan Cluster, 4)
	run := func(ctx context.Context, cluster Cluster) error {
		started <- cluster
		<-ctx.Done()
		return nil
	}
	workers := make(map[string]worker)
	defer func() {
		for _, w := range workers {
			w.cancel()
			<-w.done
		}
	}()
	sync := func() {
		syncWorkers(
			ctx,
			registry,
			run,
			zap.NewNop(),
			workers,
		)
	}
	await := func(done <-chan struct{}) {
		t.Helper()

		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("worker did not stop")
		}
	}

	sync()
	if len(workers) != 0 {
		t.Fatalf("empty registry started %d workers", len(workers))
	}
	first := Cluster{"00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000011", "/clusters/first"}
	second := Cluster{"00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000012", "/clusters/second"}
	for _, cluster := range []Cluster{first, second} {
		_, err := registry.db.ExecContext(
			ctx,
			"INSERT INTO kubernetes_clusters (id, organization_id, kubeconfig_path) VALUES ($1, $2, $3)",
			cluster.ID,
			cluster.OrganizationID,
			cluster.KubeconfigPath,
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	sync()
	got := make(map[string]Cluster)
	for range 2 {
		select {
		case cluster := <-started:
			got[cluster.ID] = cluster
		case <-ctx.Done():
			t.Fatal("workers did not start")
		}
	}
	if got[first.ID] != first || got[second.ID] != second {
		t.Fatalf("unexpected cluster worker configuration: %v", got)
	}

	if enabled, err := registry.IsEnabled(ctx, first.ID); err != nil || !enabled {
		t.Fatalf("registered cluster: enabled=%t, err=%v", enabled, err)
	}

	stopped := workers[first.ID].done
	unchanged := workers[second.ID].done
	if _, err := registry.db.ExecContext(ctx, "UPDATE kubernetes_clusters SET enabled = false WHERE id = $1", first.ID); err != nil {
		t.Fatal(err)
	}
	sync()
	await(stopped)
	sync()
	if len(workers) != 1 || workers[second.ID].done != unchanged {
		t.Fatal("disabling one cluster changed the other worker")
	}

	if enabled, err := registry.IsEnabled(ctx, first.ID); err != nil || enabled {
		t.Fatalf("disabled cluster: enabled=%t, err=%v", enabled, err)
	}

	second.KubeconfigPath = "/clusters/second-rotated"
	_, err = registry.db.ExecContext(
		ctx,
		"UPDATE kubernetes_clusters SET kubeconfig_path = $1 WHERE id = $2",
		second.KubeconfigPath,
		second.ID,
	)
	if err != nil {
		t.Fatal(err)
	}
	sync()
	await(unchanged)
	sync()
	select {
	case cluster := <-started:
		if cluster != second {
			t.Fatalf("restarted worker: got %+v, want %+v", cluster, second)
		}
	case <-ctx.Done():
		t.Fatal("worker did not restart")
	}
}
