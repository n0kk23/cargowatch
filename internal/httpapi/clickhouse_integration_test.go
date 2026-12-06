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

	"github.com/cilium/tetragon/api/v1/tetragon"
	"github.com/google/uuid"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/audit"
	auditservice "cargowatch/internal/event/audit/service"
	execservice "cargowatch/internal/event/exec/service"
	"cargowatch/internal/event/image"
	imageservice "cargowatch/internal/event/image/service"
	"cargowatch/internal/event/process"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpx"
	"cargowatch/internal/testpayload"
)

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
	db, err := eventstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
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
	seedLegacyHistory(t, ctx, previous)
	if err := provider.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err == nil {
		t.Fatal("unexpected readiness before the organization migration")
	}

	for range 2 {
		if err := eventstore.Migrate(ctx, dsn); err != nil {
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
			"SELECT count() FROM goose_db_version WHERE version_id IN (1, 2, 3, 4)",
		).Scan(&versions); err != nil {
			t.Fatal(err)
		}
		if versions != 4 {
			t.Fatalf("recorded migration versions = %d, want 4", versions)
		}
	}
	checkMigrationVersions()
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}
	checkLegacyHistory(t, ctx, migrationDB, db)

	config := Config{
		Audit:       auditservice.New(db),
		Runtime:     processservice.New(db),
		Images:      imageservice.New(db),
		ExecMatcher: execservice.New(db),
		CheckReady:  db.Check,
	}
	handler := New(config)
	for _, path := range []string{"/healthz", "/readyz", testOrganizationPath + "/events", testOrganizationPath + "/runtime/events", testOrganizationPath + "/images/events"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, body = %q", path, response.Code, response.Body)
		}
	}
	if page := getPage(t, handler, testOrganizationPath+"/events"); len(page.Items) != 0 {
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
	config.FindClusterOrganization = testIngestCluster
	handler = New(config)
	for range 2 {
		request := httptest.NewRequest(http.MethodPost, "/v1/ingest/"+testClusterID+"/kubernetes-audit", strings.NewReader(list))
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
	if err := eventstore.Migrate(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	checkMigrationVersions()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := eventstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })

	images := imageservice.New(reader)
	handler = New(Config{
		FindClusterOrganization: testIngestCluster,
		Audit:                   auditservice.New(reader),
		Runtime:                 processservice.New(reader),
		ExecMatcher:             execservice.New(reader),
		Images:                  images,
		CheckReady:              reader.Check,
	})
	path := testOrganizationPath + "/events?" + url.Values{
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
		verifyExecCorrelation(t, handler, clusterID)
	})
	t.Run("image audit", func(t *testing.T) {
		checkImageAudit(t, handler, images, clusterID)
	})
	t.Run("organization scopes", func(t *testing.T) {
		const otherOrganization = "00000000-0000-0000-0000-000000000012"
		const otherPath = "/v1/organizations/" + otherOrganization
		otherEvent := firstEvent
		otherEvent.User.Username = "other"
		otherHandler := New(Config{
			Audit: auditservice.New(reader),
			FindClusterOrganization: func(context.Context, string) (string, error) {
				return otherOrganization, nil
			},
		})
		payload := testpayload.Audit(t, otherEvent)
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/ingest/"+clusterID+"/kubernetes-audit", strings.NewReader(payload))
		otherHandler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest second organization: status = %d, body = %s", response.Code, response.Body)
		}

		foreign := getPage(t, handler, otherPath+"/events?cluster_id="+clusterID)
		if len(foreign.Items) != 1 || foreign.Items[0].Actor.Username != "other" {
			t.Fatalf("unexpected second organization page: %+v", foreign)
		}
		original := getPage(t, handler, testOrganizationPath+"/events?cluster_id="+clusterID)
		if len(original.Items) < 2 || len(getPage(t, handler, testOrganizationPath+"/events?actor=other").Items) != 0 {
			t.Fatalf("unexpected first organization page: %+v", original)
		}

		for _, association := range []string{"/runtime/events", "/images/events"} {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, otherPath+association, nil))
			if response.Code != http.StatusOK || strings.TrimSpace(response.Body.String()) != `{"items":[]}` {
				t.Errorf("%s: status = %d, body = %s", association, response.Code, response.Body)
			}
		}
		response = httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, otherPath+"/events/first-exec/runtime?cluster_id="+clusterID, nil))
		if response.Code != http.StatusNotFound {
			t.Errorf("correlation across organizations: status = %d, want %d", response.Code, http.StatusNotFound)
		}
	})

}

func seedLegacyHistory(t *testing.T, ctx context.Context, conn *sql.DB) {
	t.Helper()
	fixtures := []struct {
		table   string
		payload any
	}{
		{"cargo_audit_events", audit.Event{ClusterID: "legacy", AuditID: "original"}},
		{"cargo_runtime_events", process.Event{ClusterID: "legacy", ExecID: "original"}},
		{"cargo_image_events", image.Event{ClusterID: "legacy", ID: "original"}},
	}
	for _, fixture := range fixtures {
		payload, err := json.Marshal(fixture.payload)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO "+fixture.table+" (cluster_id, payload) VALUES (?, ?)", "legacy", string(payload)); err != nil {
			t.Fatal(err)
		}
	}
}

func checkLegacyHistory(t *testing.T, ctx context.Context, conn *sql.DB, store *eventstore.ClickHouse) {
	t.Helper()
	cluster := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	organization := uuid.MustParse("00000000-0000-4000-8000-000000000002")
	resolve := func(_ context.Context, id uuid.UUID) (uuid.UUID, error) {
		if id != cluster {
			return uuid.Nil, nil
		}
		return organization, nil
	}
	if err := store.RestoreLegacyHistory(ctx, nil, resolve); err == nil {
		t.Fatal("restored history with an unresolved legacy cluster")
	}
	for range 2 {
		if err := store.RestoreLegacyHistory(ctx, map[string]uuid.UUID{"legacy": cluster}, resolve); err != nil {
			t.Fatal(err)
		}
	}
	tables := []struct{ name, key string }{
		{"cargowatch_audit_events", "auditId"},
		{"cargowatch_runtime_events", "execId"},
		{"cargowatch_image_events", "id"},
	}
	for _, table := range tables {
		query := "SELECT count(), any(cluster_id), any(JSONExtractString(payload, 'clusterId')), any(JSONExtractString(payload, ?)) FROM " + table.name +
			" WHERE organization_id = ?"
		var count uint64
		var clusterID, payloadCluster, marker string
		err := conn.QueryRowContext(ctx, query, table.key, organization.String()).Scan(&count, &clusterID, &payloadCluster, &marker)
		if err != nil {
			t.Fatal(err)
		}
		if count != 1 || clusterID != cluster.String() || payloadCluster != clusterID || marker != "original" {
			t.Fatalf("%s restore produced %d rows, cluster %q, payload cluster %q, marker %q", table.name, count, clusterID, payloadCluster, marker)
		}
	}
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
		request := httptest.NewRequest(http.MethodPost, "/v1/ingest/"+testClusterID+"/tetragon", strings.NewReader(payload))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest status = %d, body = %q", response.Code, response.Body)
		}
	}

	path := testOrganizationPath + "/runtime/events?" + url.Values{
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
