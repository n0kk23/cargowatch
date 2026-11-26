//go:build integration

package clusterregistry

import (
	"context"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestPostgresClusterOrganizations(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	connectionString := func(endpoint string) string {
		dsn := url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword("cargowatch", "integration-only"),
			Host:     endpoint,
			Path:     "/cargowatch",
			RawQuery: "sslmode=disable",
		}
		return dsn.String()
	}

	container, err := testcontainers.Run(
		ctx,
		"docker.io/postgres:17",
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_DB":       "cargowatch",
			"POSTGRES_USER":     "cargowatch",
			"POSTGRES_PASSWORD": "integration-only",
		}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithWaitStrategy(wait.ForSQL("5432/tcp", "pgx", func(host string, port network.Port) string {
			return connectionString(net.JoinHostPort(host, port.Port()))
		}).WithStartupTimeout(2*time.Minute)),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := container.Endpoint(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	dsn := connectionString(endpoint)
	for range 2 {
		if err := Migrate(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}

	registry, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	const firstCluster = "00000000-0000-0000-0000-000000000001"
	const secondCluster = "00000000-0000-0000-0000-000000000002"
	const firstOrg = "00000000-0000-0000-0000-000000000011"
	const secondOrg = "00000000-0000-0000-0000-000000000012"

	checkOrganization := func(cluster, want string) {
		t.Helper()

		got, err := registry.FindEnabledClusterOrganization(ctx, cluster)
		if err != nil || got != want {
			t.Fatalf("cluster %s: organization = %q, want %q, error = %v", cluster, got, want, err)
		}
	}

	checkOrganization(firstCluster, "")
	for _, cluster := range []struct{ id, organization string }{
		{firstCluster, firstOrg},
		{secondCluster, secondOrg},
	} {
		_, err := registry.db.ExecContext(
			ctx,
			"INSERT INTO kubernetes_clusters (id, organization_id) VALUES ($1, $2)",
			cluster.id,
			cluster.organization,
		)
		if err != nil {
			t.Fatal(err)
		}
	}

	checkOrganization(firstCluster, firstOrg)
	checkOrganization(secondCluster, secondOrg)
	checkOrganization("invalid", "")

	if _, err := registry.db.ExecContext(ctx, "UPDATE kubernetes_clusters SET enabled = false WHERE id = $1", firstCluster); err != nil {
		t.Fatal(err)
	}
	checkOrganization(firstCluster, "")
	checkOrganization(secondCluster, secondOrg)
}
