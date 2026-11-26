//go:build integration

package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"google.golang.org/protobuf/types/known/timestamppb"
	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service/auditsvc"
	"cargowatch/internal/service/eventstore"
	"cargowatch/internal/service/execmatch"
	"cargowatch/internal/service/runtimesvc"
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
			"SELECT count() FROM goose_db_version WHERE version_id IN (1, 2)",
		).Scan(&versions); err != nil {
			t.Fatal(err)
		}
		if versions != 2 {
			t.Fatalf("recorded migration versions = %d, want 2", versions)
		}
	}
	checkMigrationVersions()
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}

	clusterID := testClusterID + "-" + time.Now().UTC().Format("20060102150405.000000000")
	firstEvent := auditv1.Event{
		AuditID: "b", Stage: auditv1.StageResponseComplete, Verb: "get",
		User:                     authv1.UserInfo{Username: "O'Neil"},
		ObjectRef:                &auditv1.ObjectReference{Resource: "pods", Namespace: "demo"},
		ResponseStatus:           &metav1.Status{Code: http.StatusOK},
		RequestReceivedTimestamp: metav1.NewMicroTime(time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC)),
		StageTimestamp:           metav1.NewMicroTime(time.Date(2026, 11, 21, 15, 1, 1, 654321000, time.UTC)),
	}
	secondEvent := firstEvent
	secondEvent.AuditID = "a"
	list := testpayload.Audit(t, firstEvent, secondEvent)
	handler := New(Config{
		Audit:      auditsvc.New(db, clusterID),
		Runtime:    runtimesvc.New(db, clusterID),
		CheckReady: db.Check,
	})
	for range 2 {
		request := httptest.NewRequest(http.MethodPost, "/v1/ingest/kubernetes-audit", strings.NewReader(list))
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

	handler = New(Config{
		Audit:       auditsvc.New(reader, clusterID),
		Runtime:     runtimesvc.New(reader, clusterID),
		ExecMatcher: execmatch.New(reader),
		CheckReady:  reader.Check,
	})
	path := "/v1/events?" + url.Values{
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
}

func verifyTetragonRoundTrip(t *testing.T, handler http.Handler, clusterID string) {
	t.Helper()
	at := time.Date(2026, 11, 21, 15, 1, 0, 123456789, time.UTC)
	pod := &tetragon.Pod{
		Name: "demo", Namespace: "default",
		Container: &tetragon.Container{Name: "app", Id: "containerd://one"},
	}
	payload := testpayload.Tetragon(t,
		testpayload.ProcessExec("node-a", at, &tetragon.Process{ExecId: "exec-1", Binary: "/bin/sh", Arguments: "discard-me", Pod: pod}),
		&tetragon.GetEventsResponse{
			NodeName: "node-a",
			Time:     timestamppb.New(at.Add(time.Minute)),
			Event: &tetragon.GetEventsResponse_ProcessExit{ProcessExit: &tetragon.ProcessExit{
				Status:  7,
				Process: &tetragon.Process{ExecId: "exec-1", Binary: "/bin/sh", Pod: pod},
			}},
		},
	)
	for range 2 {
		request := httptest.NewRequest(http.MethodPost, "/v1/ingest/tetragon", strings.NewReader(payload))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest status = %d, body = %q", response.Code, response.Body)
		}
	}

	path := "/v1/runtime/events?" + url.Values{
		"cluster_id": {clusterID},
		"namespace":  {"default"},
		"pod":        {"demo"},
		"container":  {"app"},
		"exec_id":    {"exec-1"},
		"limit":      {"1"},
	}.Encode()
	read := func(path string) httpx.EventPage[runtimeevent.ProcessEvent] {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "discard-me") {
			t.Fatalf("list status = %d, body = %q", response.Code, response.Body)
		}
		var page httpx.EventPage[runtimeevent.ProcessEvent]
		if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}

	first := read(path)
	if len(first.Items) != 1 || first.Items[0].Type != "process_exit" || first.Items[0].ExitStatus == nil ||
		*first.Items[0].ExitStatus != 7 || first.NextCursor == "" {
		t.Fatalf("unexpected exit page: %+v", first)
	}

	second := read(path + "&cursor=" + first.NextCursor)
	if len(second.Items) != 1 || second.Items[0].Type != "process_exec" || second.Items[0].ContainerID != "containerd://one" ||
		second.NextCursor != "" {
		t.Fatalf("unexpected exec page: %+v", second)
	}
}
