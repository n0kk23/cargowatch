//go:build integration

package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	alertservice "cargowatch/internal/event/alert/service"
	auditservice "cargowatch/internal/event/audit/service"
	deploymentservice "cargowatch/internal/event/deployment/service"
	execservice "cargowatch/internal/event/exec/service"
	imageservice "cargowatch/internal/event/image/service"
	"cargowatch/internal/event/process"
	processservice "cargowatch/internal/event/process/service"
	timelineservice "cargowatch/internal/event/timeline/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/httpx"
	"cargowatch/internal/secret"
	"cargowatch/internal/testpayload"
)

const execNetworkFlowLimit = 2 // observations returned per investigation fixture

func TestClickHouseAuditRoundTrip(t *testing.T) {
	startup, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	container, err := clickhouse.Run(startup, "docker.io/clickhouse/clickhouse-server:26.8",
		clickhouse.WithDatabase("cargowatch"),
		clickhouse.WithUsername("cargowatch"),
		clickhouse.WithPassword("integration-only"),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancelQuery := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelQuery()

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
	previous, err := sql.Open("clickhouse", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = previous.Close() })
	provider, err := goose.NewProvider(goose.DialectClickHouse, previous, os.DirFS("../eventstore/sql/migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 3); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	if err := db.Check(ctx); err == nil {
		t.Fatal("unexpected readiness on the old schema")
	}

	if _, err := provider.UpTo(ctx, 4); err != nil {
		t.Fatal(err)
	}
	seedPreviousImageObservations(t, previous)
	if err := db.Check(ctx); err == nil {
		t.Fatal("unexpected readiness before the cluster-scoped migration")
	}
	if _, err := provider.UpTo(ctx, 6); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err == nil {
		t.Fatal("unexpected readiness before the deployment change migration")
	}

	const previousMigration = 8
	if _, err := provider.UpTo(ctx, previousMigration); err != nil {
		t.Fatal(err)
	}
	const existingRule = "existing-rule"
	if err := queries.New(previous).InsertLegacyDetectionAlert(ctx, queries.InsertLegacyDetectionAlertParams{
		ArgCluster: "migration-cluster",
		ArgTime:    1,
		ArgSource:  string(detection.KubernetesAudit),
		ArgRule:    existingRule,
		ArgKey:     "{}",
	}); err != nil {
		t.Fatal(err)
	}
	const beforeNetworkFlows = 9
	if _, err := provider.UpTo(ctx, beforeNetworkFlows); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err == nil {
		t.Fatal("unexpected readiness before the network flow migration")
	}
	const latestMigration = 11
	if _, err := provider.UpTo(ctx, latestMigration-1); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err == nil {
		t.Fatal("unexpected readiness before the Pod security migration")
	}
	for range 2 {
		if err := eventstore.Migrate(ctx, database); err != nil {
			t.Fatal(err)
		}
	}
	migrationDB, err := sql.Open("clickhouse", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = migrationDB.Close() })
	checkMigrationVersions := func() {
		t.Helper()
		var versions uint64
		if err := migrationDB.QueryRowContext(ctx,
			"SELECT count() FROM goose_db_version WHERE version_id BETWEEN 1 AND ?", latestMigration,
		).Scan(&versions); err != nil {
			t.Fatal(err)
		}
		if versions != latestMigration {
			t.Fatalf("recorded migration versions = %d, want %d", versions, latestMigration)
		}
	}
	checkMigrationVersions()
	existingAlerts, err := queries.New(migrationDB).ListDetectionAlerts(ctx, queries.ListDetectionAlertsParams{ArgRule: existingRule})
	if err != nil || len(existingAlerts) != 1 || existingAlerts[0].Sequence != "" {
		t.Fatalf("existing alerts = %+v, error = %v", existingAlerts, err)
	}
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}

	config := Config{
		Audit:       auditservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		Runtime:     processservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		Images:      imageservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		ExecMatcher: execservice.New(db, execNetworkFlowLimit, event.DefaultReadTimeout),
		CheckReady:  db.Check,
	}
	handler := New(config)
	checkMigratedImageObservations(t, db)
	checkDeploymentChanges(t, deploymentservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}))
	for _, path := range []string{"/healthz", "/readyz", testAPIPath + "/events?cluster_id=" + testClusterID, testAPIPath + "/runtime/events?cluster_id=" + testClusterID, testAPIPath + "/images/events?cluster_id=" + testClusterID} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, body = %q", path, response.Code, response.Body)
		}
	}
	if page := getPage(t, handler, testAPIPath+"/events?cluster_id="+testClusterID); len(page.Items) != 0 {
		t.Fatalf("expected empty audit page, got %+v", page)
	}
	for _, path := range []string{"/v1/ingest/" + testClusterID + "/kubernetes-audit", "/v1/ingest/" + testClusterID + "/tetragon", "/v1/ingest/" + testClusterID + "/image-observations"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("POST %s: status = %d, want %d", path, response.Code, http.StatusNotFound)
		}
	}

	const clusterID = testClusterID
	filler := randfill.NewWithSeed(1)
	requested := time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC)
	firstEvent := testpayload.NewAuditEvent(filler, "b", requested, requested.Add(530_865*time.Microsecond))
	firstEvent.User.Username = "O'Neil"
	firstEvent.ObjectRef = &auditv1.ObjectReference{Resource: "pods", Namespace: "demo"}
	firstEvent.ResponseStatus = &metav1.Status{Code: http.StatusOK}
	secondEvent := firstEvent
	secondEvent.AuditID = "a"
	list := testpayload.Audit(t, firstEvent, secondEvent)
	config.IsClusterEnabled = testIngestCluster
	config.HTTPImportToken = testImportToken
	handler = New(config)
	for range 2 {
		request := newImportRequest("/v1/ingest/"+testClusterID+"/kubernetes-audit", strings.NewReader(list))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest status = %d, body = %q", response.Code, response.Body)
		}
	}
	// Recreate the state of an existing installation with event data and no Goose metadata.
	if _, err := migrationDB.ExecContext(ctx, "DROP TABLE goose_db_version"); err != nil {
		t.Fatal(err)
	}
	if err := eventstore.Migrate(ctx, database); err != nil {
		t.Fatal(err)
	}
	checkMigrationVersions()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reader := eventstore.Open(database)
	t.Cleanup(func() { _ = reader.Close() })

	images := imageservice.New(reader, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout})
	handler = New(Config{
		IsClusterEnabled:    testIngestCluster,
		HTTPImportToken:     testImportToken,
		Audit:               auditservice.New(reader, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		Alerts:              alertservice.New(reader, nil, 0, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultAlertStatusTimeout}),
		Runtime:             processservice.New(reader, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		ExecMatcher:         execservice.New(reader, execNetworkFlowLimit, event.DefaultReadTimeout),
		PodTimeline:         timelineservice.New(reader, event.DefaultReadTimeout),
		PodHistoryMaxWindow: time.Hour,
		Images:              images,
		CheckReady:          reader.Check,
	})
	path := testAPIPath + "/events?" + url.Values{
		"actor":      {"O'Neil"},
		"cluster_id": {clusterID},
		"namespace":  {"demo"},
		"outcome":    {"accepted"},
		"limit":      {"1"},
	}.Encode()

	first := getPage(t, handler, path)
	if len(first.Items) != 1 || first.Items[0].AuditID != "b" || first.NextCursor == "" {
		t.Fatalf("unexpected first page: %+v", first)
	}

	second := getPage(t, handler, path+"&cursor="+first.NextCursor)
	if len(second.Items) != 1 || second.Items[0].AuditID != "a" || second.NextCursor != "" {
		t.Fatalf("unexpected second page: %+v", second)
	}

	t.Run("Tetragon lifecycle", func(t *testing.T) {
		verifyTetragonRoundTrip(t, handler, clusterID)
	})
	t.Run("exec correlation", func(t *testing.T) {
		verifyExecCorrelation(t, handler, reader, clusterID)
	})
	t.Run("alert feed", func(t *testing.T) {
		verifyAlertFeed(t, handler, reader, clusterID)
	})
	t.Run("pod timeline", func(t *testing.T) {
		verifyPodTimeline(t, handler, reader, clusterID)
	})
	t.Run("image audit", func(t *testing.T) {
		checkImageAudit(t, handler, images, clusterID)
	})
	t.Run("cluster filters", func(t *testing.T) {
		const otherCluster = "00000000-0000-0000-0000-000000000012"
		otherEvent := firstEvent
		otherEvent.User.Username = "other"
		otherHandler := New(Config{
			HTTPImportToken: testImportToken,
			Audit:           auditservice.New(reader, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
			IsClusterEnabled: func(_ context.Context, id uuid.UUID) (bool, error) {
				return id.String() == otherCluster, nil
			},
		})
		payload := testpayload.Audit(t, otherEvent)
		response := httptest.NewRecorder()
		request := newImportRequest("/v1/ingest/"+otherCluster+"/kubernetes-audit", strings.NewReader(payload))
		otherHandler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest second cluster: status = %d, body = %s", response.Code, response.Body)
		}

		foreign := getPage(t, handler, testAPIPath+"/events?cluster_id="+otherCluster)
		if len(foreign.Items) != 1 || foreign.Items[0].Actor.Username != "other" {
			t.Fatalf("unexpected second cluster page: %+v", foreign)
		}
		original := getPage(t, handler, testAPIPath+"/events?cluster_id="+clusterID)
		if len(original.Items) < 2 || len(getPage(t, handler, testAPIPath+"/events?actor=other&cluster_id="+clusterID).Items) != 0 {
			t.Fatalf("unexpected first cluster page: %+v", original)
		}

		for _, association := range []string{"/runtime/events", "/images/events"} {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, testAPIPath+association+"?cluster_id="+otherCluster, nil))
			if response.Code != http.StatusOK || strings.TrimSpace(response.Body.String()) != `{"items":[]}` {
				t.Errorf("%s: status = %d, body = %s", association, response.Code, response.Body)
			}
		}
		response = httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, testAPIPath+"/events/first-exec/runtime?cluster_id="+otherCluster, nil))
		if response.Code != http.StatusNotFound {
			t.Errorf("correlation across clusters: status = %d, want %d", response.Code, http.StatusNotFound)
		}
	})

}

func verifyTetragonRoundTrip(t *testing.T, handler http.Handler, clusterID string) {
	t.Helper()
	at := time.Date(2026, 11, 21, 15, 1, 0, 123456789, time.UTC)
	pod := &tetragon.Pod{
		Name: "demo", Namespace: "default",
		Container: &tetragon.Container{Name: "app", Id: "containerd://one"},
	}
	filler := randfill.NewWithSeed(1)
	exec := testpayload.NewProcess(filler, "exec-1", pod)
	exec.Binary = "/bin/sh"
	exec.Arguments = "discard-me"
	exit := testpayload.NewProcess(filler, "exec-1", pod)
	exit.Binary = exec.Binary
	payload := testpayload.Tetragon(t,
		testpayload.ProcessExec("node-a", at, exec),
		&tetragon.GetEventsResponse{
			NodeName: "node-a",
			Time:     timestamppb.New(at.Add(time.Minute)),
			Event: &tetragon.GetEventsResponse_ProcessExit{ProcessExit: &tetragon.ProcessExit{
				Status:  7,
				Process: exit,
			}},
		},
	)
	for range 2 {
		request := newImportRequest("/v1/ingest/"+testClusterID+"/tetragon", strings.NewReader(payload))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest status = %d, body = %q", response.Code, response.Body)
		}
	}

	path := testAPIPath + "/runtime/events?" + url.Values{
		"cluster_id": {clusterID},
		"namespace":  {"default"},
		"pod":        {"demo"},
		"container":  {"app"},
		"exec_id":    {"exec-1"},
		"limit":      {"1"},
	}.Encode()
	read := func(path string) httpx.EventPage[process.Event] {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "discard-me") {
			t.Fatalf("list status = %d, body = %q", response.Code, response.Body)
		}
		var page httpx.EventPage[process.Event]
		if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}

	first := read(path)
	if len(first.Items) != 1 || first.Items[0].Type != process.Exit || first.Items[0].ExitStatus == nil ||
		*first.Items[0].ExitStatus != 7 || first.NextCursor == "" {
		t.Fatalf("unexpected exit page: %+v", first)
	}

	second := read(path + "&cursor=" + first.NextCursor)
	if len(second.Items) != 1 || second.Items[0].Type != process.Exec || second.Items[0].ContainerID != "containerd://one" ||
		second.NextCursor != "" {
		t.Fatalf("unexpected exec page: %+v", second)
	}
}
