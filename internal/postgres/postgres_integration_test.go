//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"cargowatch/internal/cluster"
	clusterservice "cargowatch/internal/cluster/service"
	"cargowatch/internal/event/audit"
	auditservice "cargowatch/internal/event/audit/service"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/httpx"
	"cargowatch/internal/organization"
	organizationservice "cargowatch/internal/organization/service"
	"cargowatch/internal/postgres"
	"cargowatch/internal/testpayload"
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
	db, err := postgres.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	probes := httpapi.New(httpapi.Config{
		CheckReady:    func(context.Context) error { return nil },
		CheckRegistry: func(ctx context.Context) error { return postgres.CheckRegistry(ctx, db) },
	})
	checkReady := func(want int) {
		t.Helper()

		response := httptest.NewRecorder()
		probes.ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil))
		if response.Code != want {
			t.Fatalf("readiness = %d, want %d, body = %s", response.Code, want, response.Body)
		}
	}

	checkReady(http.StatusServiceUnavailable)
	for range 2 {
		if err := postgres.Migrate(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}
	checkReady(http.StatusOK)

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

	checkReady(http.StatusServiceUnavailable)
	if _, err := docker.ContainerUnpause(ctx, containerID, client.ContainerUnpauseOptions{}); err != nil {
		t.Fatal(err)
	}
	checkReady(http.StatusOK)

	organizations := organizationservice.New(postgres.NewOrganizationStore(db))
	clusters := clusterservice.New(postgres.NewClusterStore(db))
	agents := postgres.NewAgentStore(db)

	firstOrganization, err := organizations.CreateOrganization(ctx)
	if err != nil {
		t.Fatal(err)
	}
	initialCluster, err := clusters.CreateCluster(ctx, firstOrganization.ID)
	if err != nil {
		t.Fatal(err)
	}
	firstOrg := firstOrganization.ID.String()
	firstCluster := initialCluster.ID.String()

	const organizationsPath = "/v1/organizations"
	const missingOrg = "00000000-0000-0000-0000-000000000012"
	router := httpapi.New(httpapi.Config{
		Organizations:           organizations,
		Clusters:                clusters,
		RegistryAuth:            httpapi.RegistryAuthStub{},
		FindClusterOrganization: clusters.FindEnabledClusterOrganization,
		Audit:                   auditservice.New(auditHistory{organizationID: firstOrg, clusterID: firstCluster}),
	})

	request := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()

		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(body)))
		if response.Code != want {
			t.Fatalf("%s %s: status = %d, want %d, body = %s", method, path, response.Code, want, response.Body)
		}
		return response
	}

	listClusters := func(path string) []cluster.Cluster {
		t.Helper()

		response := request(http.MethodGet, path, "", http.StatusOK)
		var items []cluster.Cluster
		if err := json.Unmarshal(response.Body.Bytes(), &items); err != nil {
			t.Fatal(err)
		}
		return items
	}

	request(http.MethodPost, organizationsPath+"/"+missingOrg+"/clusters", "", http.StatusNotFound)

	organizationResponse := request(http.MethodPost, organizationsPath, "", http.StatusCreated)
	var registeredOrganization organization.Organization
	if err := json.Unmarshal(organizationResponse.Body.Bytes(), &registeredOrganization); err != nil {
		t.Fatal(err)
	}
	if registeredOrganization.ID == uuid.Nil || registeredOrganization.ID.Version() != 4 {
		t.Fatalf("expected a generated v4 organization UUID, got %s", registeredOrganization.ID)
	}
	if registeredOrganization.Version != 1 || registeredOrganization.CreatedAt.IsZero() || !registeredOrganization.UpdatedAt.Equal(registeredOrganization.CreatedAt) {
		t.Fatalf("unexpected organization metadata: %+v", registeredOrganization)
	}
	secondOrg := registeredOrganization.ID.String()
	secondClusterPath := organizationsPath + "/" + secondOrg + "/clusters"
	if items := listClusters(secondClusterPath); items == nil || len(items) != 0 {
		t.Fatalf("expected an empty list for the new organization, got %+v", items)
	}
	created := request(http.MethodPost, secondClusterPath, "", http.StatusCreated)
	var registeredCluster cluster.Cluster
	if err := json.Unmarshal(created.Body.Bytes(), &registeredCluster); err != nil {
		t.Fatal(err)
	}
	if registeredCluster.OrganizationID.String() != secondOrg || registeredCluster.ID == uuid.Nil || registeredCluster.ID.Version() != 4 {
		t.Fatalf("expected a generated v4 UUID and organization %s, got %+v", secondOrg, registeredCluster)
	}
	if !registeredCluster.IsEnabled || registeredCluster.Version != 1 || registeredCluster.CreatedAt.IsZero() || !registeredCluster.UpdatedAt.Equal(registeredCluster.CreatedAt) {
		t.Fatalf("unexpected cluster metadata: %+v", registeredCluster)
	}
	secondCluster := registeredCluster.ID.String()

	firstAgent := uuid.MustParse("00000000-0000-0000-0000-000000000101")
	secondAgent := uuid.MustParse("00000000-0000-0000-0000-000000000102")
	if _, err := db.ExecContext(ctx, `INSERT INTO ingest_agents (id, cluster_id) VALUES ($1, $2), ($3, $4)`,
		firstAgent, initialCluster.ID, secondAgent, registeredCluster.ID); err != nil {
		t.Fatal(err)
	}
	checkAgent := func(id, wantOrganization, wantCluster uuid.UUID) {
		t.Helper()
		gotOrganization, gotCluster, err := agents.FindEnabledAgentScope(ctx, id)
		if err != nil || gotOrganization != wantOrganization || gotCluster != wantCluster {
			t.Fatalf("agent %s: got (%s, %s, %v), want (%s, %s)", id, gotOrganization, gotCluster, err, wantOrganization, wantCluster)
		}
	}
	checkAgent(firstAgent, firstOrganization.ID, initialCluster.ID)
	checkAgent(secondAgent, registeredOrganization.ID, registeredCluster.ID)
	checkAgent(uuid.Nil, uuid.Nil, uuid.Nil)

	protected := httpapi.New(httpapi.Config{Organizations: organizations, Clusters: clusters, RegistryAuth: denyRegistry{}})
	for _, path := range []string{organizationsPath, secondClusterPath} {
		protectedResponse := httptest.NewRecorder()
		protected.ServeHTTP(protectedResponse, httptest.NewRequest(http.MethodPost, path, nil))
		if protectedResponse.Code != http.StatusUnauthorized {
			t.Fatalf("protected creation at %s: status = %d, want %d", path, protectedResponse.Code, http.StatusUnauthorized)
		}
	}

	checkOrganization := func(cluster, want string) {
		t.Helper()

		got, err := clusters.FindEnabledClusterOrganization(ctx, cluster)
		if err != nil || got != want {
			t.Fatalf("cluster %s: organization = %q, want %q, error = %v", cluster, got, want, err)
		}
	}

	checkOrganization(firstCluster, firstOrg)
	checkOrganization(secondCluster, secondOrg)
	checkOrganization("invalid", "")

	checkList := func(path, organizationID, clusterID string, enabled bool, version int64) cluster.Cluster {
		t.Helper()

		clusters := listClusters(path)
		if len(clusters) != 1 {
			t.Fatalf("expected one cluster, got %+v", clusters)
		}
		got := clusters[0]
		if got.ID.String() != clusterID || got.OrganizationID.String() != organizationID || got.IsEnabled != enabled || got.Version != version {
			t.Fatalf("cluster = %+v, want id=%s organizationId=%s enabled=%t version=%d", got, clusterID, organizationID, enabled, version)
		}
		return got
	}

	firstOrgPath := organizationsPath + "/" + firstOrg
	firstClustersPath := firstOrgPath + "/clusters"
	firstClusterPath := firstClustersPath + "/" + firstCluster
	ingestPath := "/v1/ingest/" + firstCluster + "/kubernetes-audit"
	payload := testpayload.Audit(t)
	before := checkList(firstClustersPath, firstOrg, firstCluster, true, 1)
	if before.CreatedAt.IsZero() || !before.UpdatedAt.Equal(before.CreatedAt) {
		t.Fatalf("unexpected initial cluster metadata: %+v", before)
	}
	checkList(secondClusterPath, secondOrg, secondCluster, true, 1)
	request(http.MethodPatch, secondClusterPath+"/"+firstCluster, `{"isEnabled":false,"version":1}`, http.StatusNotFound)
	request(http.MethodPatch, firstClusterPath, strings.Repeat(" ", 2_048), http.StatusRequestEntityTooLarge)
	request(http.MethodPatch, firstClusterPath, `{"isEnabled":false}`, http.StatusBadRequest)
	request(http.MethodPost, ingestPath, payload, http.StatusNoContent)
	request(http.MethodPatch, firstClusterPath, `{"isEnabled":false,"version":1}`, http.StatusNoContent)
	request(http.MethodPatch, firstClusterPath, `{"isEnabled":true,"version":1}`, http.StatusConflict)
	checkAgent(firstAgent, uuid.Nil, uuid.Nil)
	checkAgent(secondAgent, registeredOrganization.ID, registeredCluster.ID)
	checkOrganization(firstCluster, "")
	checkOrganization(secondCluster, secondOrg)
	disabled := checkList(firstClustersPath, firstOrg, firstCluster, false, 2)
	if !disabled.CreatedAt.Equal(before.CreatedAt) || !disabled.UpdatedAt.After(before.UpdatedAt) {
		t.Fatalf("unexpected metadata after update: before=%+v after=%+v", before, disabled)
	}
	checkList(secondClusterPath, secondOrg, secondCluster, true, 1)
	request(http.MethodPost, ingestPath, payload, http.StatusNotFound)

	history := request(http.MethodGet, firstOrgPath+"/events?cluster_id="+firstCluster, "", http.StatusOK)
	var page httpx.EventPage[audit.Event]
	if err := json.Unmarshal(history.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ClusterID != firstCluster {
		t.Fatalf("unexpected event history while cluster is disabled: %+v", page)
	}

	request(http.MethodPatch, firstClusterPath, `{"isEnabled":true,"version":2}`, http.StatusNoContent)
	checkAgent(firstAgent, firstOrganization.ID, initialCluster.ID)
	if _, err := db.ExecContext(ctx, `UPDATE ingest_agents SET is_enabled = false WHERE id = $1`, firstAgent); err != nil {
		t.Fatal(err)
	}
	checkAgent(firstAgent, uuid.Nil, uuid.Nil)
	checkList(firstClustersPath, firstOrg, firstCluster, true, 3)
	request(http.MethodPost, ingestPath, payload, http.StatusNoContent)

	start := make(chan struct{})
	results := make(chan int, 2)
	for range 2 {
		go func() {
			<-start
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(
				http.MethodPatch,
				firstClusterPath,
				strings.NewReader(`{"isEnabled":false,"version":3}`),
			))
			results <- response.Code
		}()
	}
	close(start)
	statuses := map[int]int{}
	for range 2 {
		statuses[<-results]++
	}
	if statuses[http.StatusNoContent] != 1 || statuses[http.StatusConflict] != 1 {
		t.Fatalf("concurrent updates: want one success and one conflict, got %v", statuses)
	}
	checkList(firstClustersPath, firstOrg, firstCluster, false, 4)

	additionalCluster, err := clusters.CreateCluster(ctx, firstOrganization.ID)
	if err != nil {
		t.Fatal(err)
	}
	items := listClusters(firstClustersPath)
	if len(items) != 2 ||
		!slices.ContainsFunc(items, func(item cluster.Cluster) bool { return item.ID == initialCluster.ID }) ||
		!slices.ContainsFunc(items, func(item cluster.Cluster) bool { return item.ID == additionalCluster.ID }) {
		t.Fatalf("expected both clusters for organization %s, got %+v", firstOrg, items)
	}
	checkList(secondClusterPath, secondOrg, secondCluster, true, 1)
	t.Run("account sessions", func(t *testing.T) {
		checkAccounts(t, ctx, db)
	})
}

type auditHistory struct {
	organizationID string
	clusterID      string
}

func (auditHistory) InsertAudit(context.Context, string, []audit.Event) error {
	return nil
}

func (history auditHistory) ListAudit(_ context.Context, query audit.Query) ([]audit.Event, error) {
	if query.OrganizationID == history.organizationID && query.ClusterID == history.clusterID {
		return []audit.Event{{ClusterID: history.clusterID}}, nil
	}
	return nil, nil
}

type denyRegistry struct{}

func (denyRegistry) ProtectRegistry(http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
}
