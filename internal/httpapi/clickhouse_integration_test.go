//go:build integration

package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"

	"cargowatch/internal/eventstore"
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

	config := testConfig
	config.ClusterID += "-" + time.Now().UTC().Format("20060102150405.000000000")
	const list = `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[
		{"auditID":"b","stage":"ResponseComplete","user":{"username":"O'Neil"},
		"objectRef":{"resource":"pods","namespace":"demo"},"verb":"get","responseStatus":{"code":200},
		"requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z","stageTimestamp":"2026-11-21T15:01:01.654321Z"},
		{"auditID":"a","stage":"ResponseComplete","user":{"username":"O'Neil"},
		"objectRef":{"resource":"pods","namespace":"demo"},"verb":"get","responseStatus":{"code":200},
		"requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z","stageTimestamp":"2026-11-21T15:01:01.654321Z"}]}`
	handler := New(db, config)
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

	handler = New(reader, config)
	path := "/v1/events?" + url.Values{
		"actor":      {"O'Neil"},
		"cluster_id": {config.ClusterID},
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
}
