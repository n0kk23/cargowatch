//go:build integration

package eventstore_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	accountservice "cargowatch/internal/account/service"
	"cargowatch/internal/cluster"
	clusterservice "cargowatch/internal/cluster/service"
	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	alertservice "cargowatch/internal/event/alert/service"
	"cargowatch/internal/event/audit"
	auditservice "cargowatch/internal/event/audit/service"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/httpx"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
	"cargowatch/internal/testpayload"
)

func TestClickHouseClusterRegistry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	container, err := clickhouse.Run(ctx, "docker.io/clickhouse/clickhouse-server:26.8",
		clickhouse.WithConfigFile("../../deploy/clickhouse/keeper.xml"),
		clickhouse.WithDatabase("cargowatch"),
		clickhouse.WithUsername("cargowatch"),
		clickhouse.WithPassword("integration-only"),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	database, err := eventstore.ParseDSN(secret.New(dsn))
	if err != nil {
		t.Fatal(err)
	}
	db := eventstore.Open(database)
	t.Cleanup(func() { _ = db.Close() })
	peer := eventstore.Open(database)
	t.Cleanup(func() { _ = peer.Close() })
	probes := httpapi.New(httpapi.Config{
		CheckReady:    func(context.Context) error { return nil },
		CheckRegistry: db.CheckRegistry,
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

	if err := eventstore.Migrate(ctx, database); err != nil {
		t.Fatal(err)
	}
	if err := eventstore.Migrate(ctx, database); err != nil {
		t.Fatal(err)
	}
	checkReady(http.StatusOK)

	t.Run("detection mode is shared and survives initialization", func(t *testing.T) {
		if err := db.InitializeDetectionMode(ctx, false); err != nil {
			t.Fatal(err)
		}
		if err := peer.InitializeDetectionMode(ctx, true); err != nil {
			t.Fatal(err)
		}
		if enabled, err := peer.DetectionEnabled(ctx); err != nil || enabled {
			t.Fatalf("detection mode after starting second replica = %t, %v, want disabled", enabled, err)
		}
		if err := peer.SetDetectionMode(ctx, true); err != nil {
			t.Fatal(err)
		}
		if err := db.InitializeDetectionMode(ctx, false); err != nil {
			t.Fatal(err)
		}
		if enabled, err := db.DetectionEnabled(ctx); err != nil || !enabled {
			t.Fatalf("detection mode after restarting first replica = %t, %v, want enabled", enabled, err)
		}
	})

	sqlDB, err := sql.Open("clickhouse", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	q := queries.New(sqlDB)
	initial, err := db.CreateCluster(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	initialID := initial.ID
	t.Run("custom detection rules take effect on another replica", func(t *testing.T) {
		base, err := detection.LoadRules("")
		if err != nil {
			t.Fatal(err)
		}
		timeouts := event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}
		router := httpapi.New(httpapi.Config{CustomDetectionRules: detection.NewManagedRules(base, db, timeouts)})
		rules := detection.NewManagedRules(base, peer, timeouts)
		const initialName = "Network Drops"
		managed := detection.ManagedRuleDefinition{
			Name:      initialName,
			Source:    detection.Hubble,
			Condition: "unknownVariable",
			Enabled:   true,
		}
		const collection = "/v1/custom-detection-rules"
		send := func(method, path string, clusterID uuid.UUID, status int) *httptest.ResponseRecorder {
			t.Helper()
			body, err := json.Marshal(managed)
			if err != nil {
				t.Fatal(err)
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequestWithContext(ctx, method, path+"?cluster_id="+clusterID.String(), strings.NewReader(string(body))))
			if response.Code != status {
				t.Fatalf("%s %s = %d, want %d, body %s", method, path, response.Code, status, response.Body)
			}
			return response
		}
		var id uuid.UUID
		check := func(clusterID uuid.UUID, matchesRule bool) {
			t.Helper()
			engine, err := rules.EngineFor(ctx, clusterID)
			if err != nil {
				t.Fatal(err)
			}
			observation := flow.Event{ClusterID: clusterID.String(), Observation: flow.Observation{Verdict: flow.Dropped}}
			matches, err := engine.MatchFlow(observation)
			if err != nil || matchesRule && (len(matches) != 1 || matches[0].RuleID != id.String()) || !matchesRule && len(matches) != 0 {
				t.Fatalf("rule matches = %v, want match %t, error = %v", matches, matchesRule, err)
			}
		}

		send(http.MethodPost, collection, initialID, http.StatusBadRequest)
		managed.Condition = `verdict == "DROPPED"`
		send(http.MethodPut, collection+"/network-drop", initialID, http.StatusBadRequest)
		send(http.MethodPut, collection+"/619ccc30-a105-4af9-9414-1493833543be", initialID, http.StatusNotFound)
		response := send(http.MethodPost, collection, initialID, http.StatusCreated)
		var created detection.ManagedRule
		if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil || created.ID == uuid.Nil() || created.Name != initialName {
			t.Fatalf("create response = %s, error = %v", response.Body, err)
		}
		id = created.ID
		item := collection + "/" + id.String()
		check(initialID, true)

		anotherCluster, err := db.CreateCluster(ctx, "Custom-rule isolation")
		if err != nil {
			t.Fatal(err)
		}
		check(anotherCluster.ID, false)
		send(http.MethodPut, item, anotherCluster.ID, http.StatusNotFound)
		if err := db.DeleteCluster(ctx, anotherCluster.ID); err != nil {
			t.Fatal(err)
		}

		const channel = "operations"
		scope := account.Scope{ClusterID: initialID}
		settings := alertservice.NewSettings(peer, rules, []string{channel}, timeouts)
		route, err := settings.CreateRoute(ctx, scope, id.String(), channel)
		if err != nil {
			t.Fatal(err)
		}

		managed.Name = "Dropped production traffic"
		send(http.MethodPut, item, initialID, http.StatusOK)
		check(initialID, true)
		ruleList, err := rules.List(ctx, initialID)
		if err != nil || len(ruleList) != 1 || ruleList[0].ID != id || ruleList[0].Name != managed.Name {
			t.Fatalf("rules after rename = %+v, error = %v", ruleList, err)
		}
		routeList, err := settings.ListRoutes(ctx, scope)
		if err != nil || len(routeList) != 1 || routeList[0].ID != route.ID || routeList[0].RuleID != id.String() {
			t.Fatalf("routes after rename = %+v, error = %v", routeList, err)
		}

		managed.Condition = `verdict == "FORWARDED"`
		send(http.MethodPut, item, initialID, http.StatusOK)
		check(initialID, false)

		managed.Enabled = false
		managed.Condition = `verdict == "DROPPED"`
		send(http.MethodPut, item, initialID, http.StatusOK)
		check(initialID, false)
	})
	firstAgent := ingestservice.AgentID(uuid.MustParse("00000000-0000-0000-0000-000000000101"))
	if err := db.RegisterAgent(ctx, firstAgent, initialID); err != nil {
		t.Fatal(err)
	}
	t.Run("Kafka batch receipts", func(t *testing.T) {
		checkKafkaBatchReceipts(t, ctx, db, peer, q, initialID)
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

	clusters := clusterservice.New(db, clusterservice.DefaultTimeout)
	agents := db
	checkAlertStatuses(t, ctx, db, peer, initialID)

	firstCluster := initialID.String()

	const clustersPath = "/v1/clusters"
	const importToken = "integration-import-token-for-tests"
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
	if err := db.RegisterAgent(ctx, secondAgent, registeredCluster.ID); err != nil {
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

	protected := httpapi.New(httpapi.Config{Clusters: clusters, Accounts: accounthandler.New(nil, accountservice.New(eventstore.NewAccountStore(db, "", "")), false)})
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
	report := ingestservice.ReadyReport{
		NodeName:              "worker-01",
		Source:                ingestservice.Tetragon,
		AgentVersion:          "0.1.0",
		ReportIntervalSeconds: fiveMinuteIntervalSeconds,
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
		active.AgentSources[0].ReportIntervalSeconds != fiveMinuteIntervalSeconds ||
		active.LastProcessedBatchAt != nil ||
		!strings.Contains(request(http.MethodGet, clustersPath, "", http.StatusOK).Body.String(), `"status":"active"`) {
		t.Fatalf("unexpected active cluster: %+v", active)
	}
	report.AgentVersion = "0.2.0"
	report.ReportIntervalSeconds = tenMinuteIntervalSeconds
	recordReady(secondAgent, true)
	report.Source = ingestservice.Hubble
	report.ReportIntervalSeconds = fiveMinuteIntervalSeconds
	recordReady(secondAgent, true)
	if err := db.RecordProcessedBatch(ctx, registeredCluster.ID, ingestservice.Audit); err != nil {
		t.Fatal(err)
	}
	updated := checkCluster(secondCluster, true, 1)
	if updated.FirstReadyAt == nil || !updated.FirstReadyAt.Equal(*active.FirstReadyAt) ||
		updated.LastProcessedBatchAt == nil || len(updated.AgentSources) != 2 ||
		len(updated.SourceProgress) != 1 || updated.SourceProgress[0].Source != ingestservice.Audit ||
		!updated.SourceProgress[0].LastProcessedBatchAt.Equal(*updated.LastProcessedBatchAt) ||
		!slices.ContainsFunc(updated.AgentSources, func(source cluster.AgentSource) bool {
			return source.Source == ingestservice.Tetragon && source.AgentVersion == report.AgentVersion &&
				source.ReportIntervalSeconds == tenMinuteIntervalSeconds
		}) ||
		!slices.ContainsFunc(updated.AgentSources, func(source cluster.AgentSource) bool {
			return source.Source == ingestservice.Hubble &&
				source.ReportIntervalSeconds == fiveMinuteIntervalSeconds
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
	if !disabled.CreatedAt.Equal(before.CreatedAt) || disabled.UpdatedAt.Before(before.UpdatedAt) {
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
	// Use the fixture's direct ClickHouse connection to seed a disabled agent.
	agentKey := firstAgent.String()
	registered, err := q.FindAgentCluster(ctx, queries.FindAgentClusterParams{AgentID: agentKey})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.WriteAgent(ctx, queries.WriteAgentParams{
		AgentID:   agentKey,
		ClusterID: registered.ClusterID,
		IsEnabled: false,
		Version:   registered.Version + 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.RegisterAgent(ctx, firstAgent, initialID); err != nil {
		t.Fatal(err)
	}
	checkAgent(firstAgent, uuid.Nil())
	recordReady(firstAgent, false)
	checkCluster(firstCluster, true, 3)
	request(http.MethodPost, ingestPath, payload, http.StatusNoContent)

	start := make(chan struct{})
	results := make(chan error, 2)
	for _, replica := range []*eventstore.ClickHouse{db, peer} {
		go func() {
			<-start
			results <- replica.SetClusterEnabled(ctx, initialID, false, 3)
		}()
	}
	close(start)
	successes, conflicts := 0, 0
	for range 2 {
		err := <-results
		switch {
		case err == nil:
			successes++
		case errors.Is(err, cluster.ErrVersionConflict):
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent updates across replicas: successes=%d conflicts=%d", successes, conflicts)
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
	accounts := eventstore.NewAccountStore(db, "", "")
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
	if err := db.RegisterAgent(ctx, secondAgent, additionalCluster.ID); err != nil {
		t.Fatal(err)
	}
	checkAgent(secondAgent, additionalCluster.ID)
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
	t.Run("revocation survives stale inserts and merges", func(t *testing.T) {
		checkRevocations(t, ctx, db, database, sqlDB, initialID)
	})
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

func checkKafkaBatchReceipts(t *testing.T, ctx context.Context, db, peer *eventstore.ClickHouse, q *queries.Queries, clusterID uuid.UUID) {
	t.Helper()

	const window = time.Minute
	const requestTimeout = 2 * time.Second // maximum time for a receipt query
	batchID := uuid.MustParse("00000000-0000-0000-0000-000000000201")
	batch := ingestservice.AcceptedBatch{
		ClusterID: clusterID,
		Batch:     ingestservice.Batch{ID: ingestservice.BatchID(batchID)},
	}
	store := eventstore.NewKafkaBatchStore(db, window, requestTimeout)
	failed := errors.New("operation failed")
	fail := func(context.Context) error { return failed }
	succeed := func(context.Context) error { return nil }
	if duplicate, err := store.PublishWithReceipt(ctx, batch, fail); duplicate || !errors.Is(err, failed) {
		t.Fatalf("failed publication: duplicate=%t, err=%v", duplicate, err)
	}
	if duplicate, err := store.PublishWithReceipt(ctx, batch, succeed); duplicate || err != nil {
		t.Fatalf("retry publication: duplicate=%t, err=%v", duplicate, err)
	}
	reopened := eventstore.NewKafkaBatchStore(peer, window, requestTimeout)
	if duplicate, err := reopened.PublishWithReceipt(ctx, batch, fail); !duplicate || err != nil {
		t.Fatalf("repeat publication: duplicate=%t, err=%v", duplicate, err)
	}
	otherCluster := batch
	otherCluster.ClusterID = uuid.MustParse("00000000-0000-0000-0000-000000000202")
	if duplicate, err := reopened.PublishWithReceipt(ctx, otherCluster, succeed); duplicate || err != nil {
		t.Fatalf("publish in another cluster: duplicate=%t, err=%v", duplicate, err)
	}
	if err := store.ProcessWithReceipt(ctx, batch, fail); !errors.Is(err, failed) {
		t.Fatalf("first processing attempt: %v", err)
	}
	if err := store.ProcessWithReceipt(ctx, batch, succeed); err != nil {
		t.Fatal(err)
	}
	if err := reopened.ProcessWithReceipt(ctx, batch, fail); err != nil {
		t.Fatalf("repeat processing: %v", err)
	}

	activeBatch := batch
	activeBatch.Batch.ID = ingestservice.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000203"))
	attemptCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if duplicate, err := store.PublishWithReceipt(attemptCtx, activeBatch, func(ctx context.Context) error {
		duplicate, err := reopened.PublishWithReceipt(ctx, activeBatch, fail)
		if duplicate || !errors.Is(err, failed) || ctx.Err() != nil {
			t.Errorf("concurrent retry before receipt: duplicate=%t, err=%v, context=%v", duplicate, err, ctx.Err())
		}
		return ctx.Err()
	}); duplicate || err != nil {
		t.Fatalf("original publication: duplicate=%t, err=%v", duplicate, err)
	}

	expiredBatch := batch
	expiredID := uuid.MustParse("00000000-0000-0000-0000-000000000204")
	expiredBatch.Batch.ID = ingestservice.BatchID(expiredID)
	if err := q.WriteKafkaReceipt(ctx, queries.WriteKafkaReceiptParams{
		ClusterID: clusterID.String(),
		BatchID:   expiredID.String(),
		ExpiresAt: time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMicro(),
	}); err != nil {
		t.Fatal(err)
	}
	if duplicate, err := reopened.PublishWithReceipt(ctx, expiredBatch, succeed); duplicate || err != nil {
		t.Fatalf("publish after expiry: duplicate=%t, err=%v", duplicate, err)
	}
}
