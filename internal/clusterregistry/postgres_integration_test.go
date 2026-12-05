//go:build integration

package clusterregistry_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/network"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"cargowatch/internal/clusterregistry"
	"cargowatch/internal/httpapi"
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
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const firstCluster = "00000000-0000-0000-0000-000000000001"
	const secondCluster = "00000000-0000-0000-0000-000000000002"
	const firstOrg = "00000000-0000-0000-0000-000000000011"
	const secondOrg = "00000000-0000-0000-0000-000000000012"

	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("sql/migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 1); err != nil {
		t.Fatal(err)
	}

	const insertCluster = "INSERT INTO kubernetes_clusters (id, organization_id) VALUES ($1, $2)"
	if _, err := db.ExecContext(ctx, insertCluster, firstCluster, firstOrg); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := clusterregistry.Migrate(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}

	var migratedOrg string
	err = db.QueryRowContext(ctx, "SELECT id::text FROM organizations WHERE id = $1", firstOrg).Scan(&migratedOrg)
	if err != nil || migratedOrg != firstOrg {
		t.Fatalf("backfilled organization = %q, want %q, error = %v", migratedOrg, firstOrg, err)
	}

	registry, err := clusterregistry.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	const organizationsPath = "/v1/organizations"
	secondClusterPath := organizationsPath + "/" + secondOrg + "/clusters"
	router := httpapi.New(httpapi.Config{Registry: registry, RegistryAuth: httpapi.RegistryAuthStub{}})

	post := func(handler http.Handler, path, id string, want int) map[string]string {
		t.Helper()

		body, err := json.Marshal(map[string]string{"id": id})
		if err != nil {
			t.Fatal(err)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
		if recorder.Code != want {
			t.Fatalf("POST %s: status = %d, want %d, body = %s", path, recorder.Code, want, recorder.Body.String())
		}
		if want != http.StatusCreated {
			return nil
		}

		var response map[string]string
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if response["id"] != id {
			t.Fatalf("created ID = %q, want %q", response["id"], id)
		}
		return response
	}
	post(router, organizationsPath, "invalid", http.StatusBadRequest)
	post(router, secondClusterPath, secondCluster, http.StatusNotFound)
	post(router, organizationsPath, firstOrg, http.StatusConflict)
	post(router, organizationsPath, secondOrg, http.StatusCreated)
	response := post(router, secondClusterPath, secondCluster, http.StatusCreated)
	if response["organizationId"] != secondOrg {
		t.Fatalf("cluster organization = %q, want %q", response["organizationId"], secondOrg)
	}
	post(router, organizationsPath+"/"+firstOrg+"/clusters", secondCluster, http.StatusConflict)

	protected := httpapi.New(httpapi.Config{Registry: registry, RegistryAuth: denyRegistry{}})
	post(protected, organizationsPath, secondOrg, http.StatusUnauthorized)
	post(protected, secondClusterPath, secondCluster, http.StatusUnauthorized)

	recorder := httptest.NewRecorder()
	oversized := strings.Repeat(" ", 2_048)
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, organizationsPath, strings.NewReader(oversized)))
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized request status = %d, want %d", recorder.Code, http.StatusRequestEntityTooLarge)
	}

	checkOrganization := func(cluster, want string) {
		t.Helper()

		got, err := registry.FindEnabledClusterOrganization(ctx, cluster)
		if err != nil || got != want {
			t.Fatalf("cluster %s: organization = %q, want %q, error = %v", cluster, got, want, err)
		}
	}

	checkOrganization(firstCluster, firstOrg)
	checkOrganization(secondCluster, secondOrg)
	checkOrganization("invalid", "")

	if _, err := db.ExecContext(ctx, "UPDATE kubernetes_clusters SET enabled = false WHERE id = $1", firstCluster); err != nil {
		t.Fatal(err)
	}
	checkOrganization(firstCluster, "")
	checkOrganization(secondCluster, secondOrg)
}

type denyRegistry struct{}

func (denyRegistry) ProtectRegistry(http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
}
