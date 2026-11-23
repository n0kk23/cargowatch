//go:build integration

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"

	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service/auditsvc"
	"cargowatch/internal/service/eventstore"
	"cargowatch/internal/service/execmatch"
	"cargowatch/internal/service/runtimesvc"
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
		if err := db.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}

	clusterID := testClusterID + "-" + time.Now().UTC().Format("20060102150405.000000000")
	const list = `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[
		{"auditID":"b","stage":"ResponseComplete","user":{"username":"O'Neil"},
		"objectRef":{"resource":"pods","namespace":"demo"},"verb":"get","responseStatus":{"code":200},
		"requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z","stageTimestamp":"2026-11-21T15:01:01.654321Z"},
		{"auditID":"a","stage":"ResponseComplete","user":{"username":"O'Neil"},
		"objectRef":{"resource":"pods","namespace":"demo"},"verb":"get","responseStatus":{"code":200},
		"requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z","stageTimestamp":"2026-11-21T15:01:01.654321Z"}]}`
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
	const payload = `{"node_name":"node-a","time":"2026-11-21T15:01:00.123456789Z","process_exec":{"process":{"exec_id":"exec-1","binary":"/bin/sh","arguments":"discard-me","pod":{"name":"demo","namespace":"default","container":{"name":"app","id":"containerd://one"}}}}}
{"node_name":"node-a","time":"2026-11-21T15:02:00.123456789Z","process_exit":{"status":7,"process":{"exec_id":"exec-1","binary":"/bin/sh","pod":{"name":"demo","namespace":"default","container":{"name":"app","id":"containerd://one"}}}}}`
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
