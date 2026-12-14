//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	accountservice "cargowatch/internal/account/service"
	"cargowatch/internal/cluster"
	clusterservice "cargowatch/internal/cluster/service"
	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	auditservice "cargowatch/internal/event/audit/service"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/httpx"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres"
	"cargowatch/internal/postgres/queries"
	"cargowatch/internal/secret"
	"cargowatch/internal/testpayload"
)

func TestPostgresClusterRegistry(t *testing.T) {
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
	database, err := postgres.ParseDSN(secret.New(dsn))
	if err != nil {
		t.Fatal(err)
	}
	db := postgres.Open(database)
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

	legacy := postgres.Open(database)
	provider, err := goose.NewProvider(goose.DialectPostgres, legacy, os.DirFS("sql/migrations"))
	if err != nil {
		_ = legacy.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	if _, err := provider.UpTo(ctx, 5); err != nil {
		t.Fatal(err)
	}

	var initialID uuid.UUID
	if err := db.QueryRowContext(ctx, `WITH organization AS (
		INSERT INTO organizations DEFAULT VALUES RETURNING id
	)
	INSERT INTO kubernetes_clusters (organization_id) SELECT id FROM organization RETURNING id`).Scan(&initialID); err != nil {
		t.Fatal(err)
	}
	firstAgent := ingestservice.AgentID(uuid.MustParse("00000000-0000-0000-0000-000000000101"))
	if _, err := db.ExecContext(ctx, "INSERT INTO ingest_agents (id, cluster_id) VALUES ($1, $2)", uuid.UUID(firstAgent), initialID); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if err := postgres.Migrate(ctx, database); err != nil {
			t.Fatal(err)
		}
	}
	checkReady(http.StatusOK)
	t.Run("Kafka batch receipts", func(t *testing.T) {
		checkKafkaBatchReceipts(t, ctx, db, initialID)
	})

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

	clusters := clusterservice.New(postgres.NewClusterStore(db), clusterservice.DefaultTimeout)
	agents := postgres.NewAgentStore(db)
	checkAlertStatuses(t, ctx, postgres.NewAlertStatusStore(db), initialID)

	firstCluster := initialID.String()

	const clustersPath = "/v1/clusters"
	const importToken = "integration-import-token"
	router := httpapi.New(httpapi.Config{
		Clusters:         clusters,
		HTTPImportToken:  secret.New(importToken),
		IsClusterEnabled: clusters.IsClusterEnabled,
		Audit:            auditservice.New(auditHistory{clusterID: firstCluster}, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
	})

	request := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()

		response := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+importToken)
		router.ServeHTTP(response, req)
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

	const clusterName = "development"
	request(http.MethodPost, clustersPath, `{"name":"   "}`, http.StatusBadRequest)
	created := request(http.MethodPost, clustersPath, `{"name":"`+clusterName+`"}`, http.StatusCreated)
	var registeredCluster cluster.Cluster
	if err := json.Unmarshal(created.Body.Bytes(), &registeredCluster); err != nil {
		t.Fatal(err)
	}
	if registeredCluster.ID == uuid.Nil() || registeredCluster.ID[6]>>4 != 4 {
		t.Fatalf("expected a generated v4 UUID, got %+v", registeredCluster)
	}
	if !registeredCluster.IsEnabled || registeredCluster.Version != 1 || registeredCluster.CreatedAt.IsZero() || !registeredCluster.UpdatedAt.Equal(registeredCluster.CreatedAt) {
		t.Fatalf("unexpected cluster metadata: %+v", registeredCluster)
	}
	if registeredCluster.Name != clusterName || registeredCluster.FirstReadyAt != nil || !strings.Contains(created.Body.String(), `"status":"pending"`) {
		t.Fatalf("expected named cluster pending its first Ready: %s", created.Body)
	}
	secondCluster := registeredCluster.ID.String()

	secondAgent := ingestservice.AgentID(uuid.MustParse("00000000-0000-0000-0000-000000000102"))
	if _, err := db.ExecContext(ctx, "INSERT INTO ingest_agents (id, cluster_id) VALUES ($1, $2)", uuid.UUID(secondAgent), registeredCluster.ID); err != nil {
		t.Fatal(err)
	}
	checkAgent := func(id ingestservice.AgentID, wantCluster uuid.UUID) {
		t.Helper()
		gotCluster, err := agents.FindEnabledAgentCluster(ctx, id)
		if err != nil || gotCluster != wantCluster {
			t.Fatalf("agent %s: got (%s, %v), want %s", id, gotCluster, err, wantCluster)
		}
	}
	checkAgent(firstAgent, initialID)
	checkAgent(secondAgent, registeredCluster.ID)
	checkAgent(ingestservice.AgentID{}, uuid.Nil())

	protected := httpapi.New(httpapi.Config{Clusters: clusters, Accounts: accounthandler.New(nil, accountservice.New(postgres.NewAccountStore(db, "", "")), false)})
	protectedResponse := httptest.NewRecorder()
	protected.ServeHTTP(protectedResponse, httptest.NewRequest(http.MethodPost, clustersPath, nil))
	if protectedResponse.Code != http.StatusUnauthorized {
		t.Fatalf("protected creation at %s: status = %d, want %d", clustersPath, protectedResponse.Code, http.StatusUnauthorized)
	}

	checkEnabled := func(clusterID uuid.UUID, want bool) {
		t.Helper()

		got, err := clusters.IsClusterEnabled(ctx, clusterID)
		if err != nil || got != want {
			t.Fatalf("cluster %s: enabled = %t, want %t, error = %v", clusterID, got, want, err)
		}
	}

	checkEnabled(initialID, true)
	checkEnabled(registeredCluster.ID, true)

	checkCluster := func(clusterID string, enabled bool, version int64) cluster.Cluster {
		t.Helper()
		for _, got := range listClusters(clustersPath) {
			if got.ID.String() != clusterID {
				continue
			}
			if got.IsEnabled != enabled || got.Version != version {
				t.Fatalf("cluster = %+v, want enabled=%t version=%d", got, enabled, version)
			}
			return got
		}
		t.Fatalf("cluster %s missing from registry", clusterID)
		return cluster.Cluster{}
	}
	firstClusterPath := clustersPath + "/" + firstCluster
	ingestPath := "/v1/ingest/" + firstCluster + "/kubernetes-audit"
	payload := testpayload.Audit(t)
	request(http.MethodPost, "/v1/ingest/invalid/kubernetes-audit", payload, http.StatusNotFound)
	before := checkCluster(firstCluster, true, 1)
	if before.CreatedAt.IsZero() || !before.UpdatedAt.Equal(before.CreatedAt) {
		t.Fatalf("unexpected initial cluster metadata: %+v", before)
	}
	checkCluster(secondCluster, true, 1)
	const (
		fiveMinuteIntervalSeconds int32 = 300
		tenMinuteIntervalSeconds  int32 = 600
	)
	interval := fiveMinuteIntervalSeconds
	report := ingestservice.ReadyReport{
		NodeName:              "worker-01",
		Source:                ingestservice.Tetragon,
		AgentVersion:          "0.1.0",
		ReportIntervalSeconds: &interval,
	}
	recordReady := func(agentID ingestservice.AgentID, want bool) {
		t.Helper()
		recorded, err := agents.RecordAgentReady(ctx, agentID, report)
		if err != nil || recorded != want {
			t.Fatalf("record Ready: got (%t, %v), want %t", recorded, err, want)
		}
	}
	recordReady(ingestservice.AgentID{}, false)
	recordReady(secondAgent, true)
	active := checkCluster(secondCluster, true, 1)
	if active.FirstReadyAt == nil || len(active.AgentSources) != 1 ||
		active.AgentSources[0].AgentID != uuid.UUID(secondAgent) ||
		active.AgentSources[0].NodeName != report.NodeName ||
		active.AgentSources[0].Source != report.Source ||
		active.AgentSources[0].AgentVersion != report.AgentVersion ||
		active.AgentSources[0].ReportedAt.Before(*active.FirstReadyAt) ||
		active.AgentSources[0].ReportIntervalSeconds == nil ||
		*active.AgentSources[0].ReportIntervalSeconds != fiveMinuteIntervalSeconds ||
		active.LastProcessedBatchAt != nil ||
		!strings.Contains(request(http.MethodGet, clustersPath, "", http.StatusOK).Body.String(), `"status":"active"`) {
		t.Fatalf("unexpected active cluster: %+v", active)
	}
	report.AgentVersion = "0.2.0"
	interval = tenMinuteIntervalSeconds
	recordReady(secondAgent, true)
	report.Source = ingestservice.Hubble
	interval = fiveMinuteIntervalSeconds
	recordReady(secondAgent, true)
	if err := postgres.NewClusterStore(db).RecordProcessedBatch(ctx, registeredCluster.ID, ingestservice.Audit); err != nil {
		t.Fatal(err)
	}
	updated := checkCluster(secondCluster, true, 1)
	if updated.FirstReadyAt == nil || !updated.FirstReadyAt.Equal(*active.FirstReadyAt) ||
		updated.LastProcessedBatchAt == nil || len(updated.AgentSources) != 2 ||
		len(updated.SourceProgress) != 1 || updated.SourceProgress[0].Source != ingestservice.Audit ||
		!updated.SourceProgress[0].LastProcessedBatchAt.Equal(*updated.LastProcessedBatchAt) ||
		!slices.ContainsFunc(updated.AgentSources, func(source cluster.AgentSource) bool {
			return source.Source == ingestservice.Tetragon && source.AgentVersion == report.AgentVersion &&
				source.ReportIntervalSeconds != nil && *source.ReportIntervalSeconds == tenMinuteIntervalSeconds
		}) ||
		!slices.ContainsFunc(updated.AgentSources, func(source cluster.AgentSource) bool {
			return source.Source == ingestservice.Hubble &&
				source.ReportIntervalSeconds != nil && *source.ReportIntervalSeconds == fiveMinuteIntervalSeconds
		}) {
		t.Fatalf("unexpected cluster after repeated Ready: %+v", updated)
	}
	if got := checkCluster(firstCluster, true, 1); got.FirstReadyAt != nil || got.LastProcessedBatchAt != nil || len(got.SourceProgress) != 0 || got.Name != firstCluster {
		t.Fatalf("Ready affected a different cluster or changed its name: %+v", got)
	}
	request(http.MethodPatch, clustersPath+"/00000000-0000-0000-0000-000000000012", `{"isEnabled":false,"version":1}`, http.StatusNotFound)
	request(http.MethodPatch, firstClusterPath, strings.Repeat(" ", 2_048), http.StatusRequestEntityTooLarge)
	request(http.MethodPatch, firstClusterPath, `{"isEnabled":false}`, http.StatusBadRequest)
	request(http.MethodPost, ingestPath, payload, http.StatusNoContent)
	request(http.MethodPatch, firstClusterPath, `{"isEnabled":false,"version":1}`, http.StatusNoContent)
	request(http.MethodPatch, firstClusterPath, `{"isEnabled":true,"version":1}`, http.StatusConflict)
	checkAgent(firstAgent, uuid.Nil())
	checkAgent(secondAgent, registeredCluster.ID)
	checkEnabled(initialID, false)
	checkEnabled(registeredCluster.ID, true)
	disabled := checkCluster(firstCluster, false, 2)
	recordReady(firstAgent, false)
	if !disabled.CreatedAt.Equal(before.CreatedAt) || !disabled.UpdatedAt.After(before.UpdatedAt) {
		t.Fatalf("unexpected metadata after update: before=%+v after=%+v", before, disabled)
	}
	checkCluster(secondCluster, true, 1)
	request(http.MethodPost, ingestPath, payload, http.StatusNotFound)

	history := request(http.MethodGet, "/v1/events?cluster_id="+firstCluster, "", http.StatusOK)
	var page httpx.EventPage[audit.Event]
	if err := json.Unmarshal(history.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ClusterID != firstCluster {
		t.Fatalf("unexpected event history while cluster is disabled: %+v", page)
	}

	request(http.MethodPatch, firstClusterPath, `{"isEnabled":true,"version":2}`, http.StatusNoContent)
	checkAgent(firstAgent, initialID)
	if _, err := db.ExecContext(ctx, `UPDATE ingest_agents SET is_enabled = false WHERE id = $1`, uuid.UUID(firstAgent)); err != nil {
		t.Fatal(err)
	}
	checkAgent(firstAgent, uuid.Nil())
	recordReady(firstAgent, false)
	checkCluster(firstCluster, true, 3)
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
	checkCluster(firstCluster, false, 4)

	additionalCluster, err := clusters.CreateCluster(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	items := listClusters(clustersPath)
	if len(items) != 3 ||
		!slices.ContainsFunc(items, func(item cluster.Cluster) bool { return item.ID == initialID }) ||
		!slices.ContainsFunc(items, func(item cluster.Cluster) bool { return item.ID == additionalCluster.ID }) {
		t.Fatalf("expected three registered clusters, got %+v", items)
	}
	checkCluster(secondCluster, true, 1)
	t.Run("account sessions", func(t *testing.T) {
		checkAccounts(t, ctx, db, initialID, registeredCluster.ID)
	})

	const deleteIssuer = "https://issuer.example/delete"
	accounts := postgres.NewAccountStore(db, "", "")
	for _, id := range []uuid.UUID{initialID, registeredCluster.ID} {
		binding := account.RoleBinding{Group: "/SOC", Grant: account.Grant{Role: account.ClusterReader, ClusterID: &id}}
		if err := accounts.GrantRole(ctx, deleteIssuer, binding); err != nil {
			t.Fatal(err)
		}
	}

	secondClusterPath := clustersPath + "/" + secondCluster
	secondIngestPath := "/v1/ingest/" + secondCluster + "/kubernetes-audit"
	request(http.MethodDelete, clustersPath+"/invalid", "", http.StatusBadRequest)
	request(http.MethodDelete, clustersPath+"/"+uuid.Nil().String(), "", http.StatusBadRequest)
	request(http.MethodPost, secondIngestPath, payload, http.StatusNoContent)
	request(http.MethodDelete, secondClusterPath, "", http.StatusNoContent)
	request(http.MethodDelete, secondClusterPath, "", http.StatusNotFound)
	request(http.MethodPost, secondIngestPath, payload, http.StatusNotFound)
	checkEnabled(registeredCluster.ID, false)
	checkAgent(secondAgent, uuid.Nil())
	recordReady(secondAgent, false)
	checkCluster(firstCluster, false, 4)
	if slices.ContainsFunc(listClusters(clustersPath), func(item cluster.Cluster) bool {
		return item.ID == registeredCluster.ID
	}) {
		t.Fatalf("deleted cluster %s is still listed", secondCluster)
	}
	bindings, err := accounts.ListRoleBindings(ctx, deleteIssuer)
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 1 || bindings[0].ClusterID == nil || *bindings[0].ClusterID != initialID {
		t.Fatalf("expected only the other cluster's role binding, got %+v", bindings)
	}
}

type auditHistory struct {
	clusterID string
}

func (auditHistory) InsertAudit(context.Context, []audit.Event) error {
	return nil
}

func (history auditHistory) ListAudit(_ context.Context, query audit.Query) ([]audit.Event, error) {
	if query.ClusterID == history.clusterID {
		return []audit.Event{{ClusterID: history.clusterID}}, nil
	}
	return nil, nil
}

func checkKafkaBatchReceipts(t *testing.T, ctx context.Context, db *sql.DB, clusterID uuid.UUID) {
	t.Helper()

	const window = time.Minute
	const requestTimeout = 2 * time.Second // maximum time for a receipt query
	batchID := uuid.MustParse("00000000-0000-0000-0000-000000000201")
	batch := ingestservice.AcceptedBatch{
		ClusterID: clusterID,
		Batch:     ingestservice.Batch{ID: ingestservice.BatchID(batchID)},
	}
	store := postgres.NewKafkaBatchStore(db, window, requestTimeout)
	failed := errors.New("operation failed")
	fail := func(context.Context) error { return failed }
	succeed := func(context.Context) error { return nil }
	if duplicate, err := store.PublishOnce(ctx, batch, fail); duplicate || !errors.Is(err, failed) {
		t.Fatalf("failed publication: duplicate=%t, err=%v", duplicate, err)
	}
	if duplicate, err := store.PublishOnce(ctx, batch, succeed); duplicate || err != nil {
		t.Fatalf("retry publication: duplicate=%t, err=%v", duplicate, err)
	}
	reopened := postgres.NewKafkaBatchStore(db, window, requestTimeout)
	if duplicate, err := reopened.PublishOnce(ctx, batch, fail); !duplicate || err != nil {
		t.Fatalf("repeat publication: duplicate=%t, err=%v", duplicate, err)
	}
	otherCluster := batch
	otherCluster.ClusterID = uuid.MustParse("00000000-0000-0000-0000-000000000202")
	if duplicate, err := reopened.PublishOnce(ctx, otherCluster, succeed); duplicate || err != nil {
		t.Fatalf("publish in another cluster: duplicate=%t, err=%v", duplicate, err)
	}
	if err := store.ProcessOnce(ctx, batch, fail); !errors.Is(err, failed) {
		t.Fatalf("first processing attempt: %v", err)
	}
	if err := store.ProcessOnce(ctx, batch, succeed); err != nil {
		t.Fatal(err)
	}
	if err := reopened.ProcessOnce(ctx, batch, fail); err != nil {
		t.Fatalf("repeat processing: %v", err)
	}

	db.SetMaxOpenConns(1)
	defer db.SetMaxOpenConns(0)
	activeBatch := batch
	activeBatch.Batch.ID = ingestservice.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000203"))
	attemptCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if duplicate, err := store.PublishOnce(attemptCtx, activeBatch, func(ctx context.Context) error {
		duplicate, err := reopened.PublishOnce(ctx, activeBatch, fail)
		if duplicate || err == nil || errors.Is(err, failed) || ctx.Err() != nil {
			t.Errorf("active claim: duplicate=%t, err=%v, context=%v", duplicate, err, ctx.Err())
		}
		return ctx.Err()
	}); duplicate || err != nil {
		t.Fatalf("own claim: duplicate=%t, err=%v", duplicate, err)
	}

	q := queries.New(db)
	expiredBatch := batch
	expiredID := uuid.MustParse("00000000-0000-0000-0000-000000000204")
	expiredBatch.Batch.ID = ingestservice.BatchID(expiredID)
	if _, err := q.ClaimKafkaBatch(ctx, queries.ClaimKafkaBatchParams{
		ClusterID:    clusterID,
		BatchID:      expiredID,
		OwnerID:      batchID,
		LeaseSeconds: -window.Seconds(),
	}); err != nil {
		t.Fatal(err)
	}
	const pruneLimit = 10 // receipt rows in one test cleanup
	if rows, err := q.PruneExpiredKafkaBatches(ctx, pruneLimit); rows != 1 || err != nil {
		t.Fatalf("prune expired receipts: rows=%d, err=%v", rows, err)
	}
	if duplicate, err := reopened.PublishOnce(ctx, expiredBatch, succeed); duplicate || err != nil {
		t.Fatalf("publish after expiry: duplicate=%t, err=%v", duplicate, err)
	}
}
