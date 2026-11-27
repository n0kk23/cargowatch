package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/audit"
	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/service/auditsvc"
	"cargowatch/internal/service/runtimesvc"
	"cargowatch/internal/testpayload"
)

const testClusterID = "demo"

func newTestHandler(auditStore testReader, runtimeStore runtimesvc.Store) http.Handler {
	return New(Config{
		Audit:      auditsvc.New(auditStore, testClusterID),
		Runtime:    runtimesvc.New(runtimeStore, testClusterID),
		CheckReady: auditStore.Check,
	})
}

type testReader struct {
	insert func([]audit.AccessEvent) error
	list   func(auditsvc.Query) ([]audit.AccessEvent, error)
	err    error
}

func (store testReader) List(_ context.Context, query auditsvc.Query) ([]audit.AccessEvent, error) {
	if store.list != nil {
		return store.list(query)
	}
	return nil, store.err
}

func (store testReader) Insert(_ context.Context, records []audit.AccessEvent) error {
	if store.insert != nil {
		return store.insert(records)
	}
	return store.err
}

func (store testReader) Check(context.Context) error {
	return store.err
}

func TestEventsPagination(t *testing.T) {
	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	filler := randfill.NewWithSeed(1)
	var newest, oldest audit.AccessEvent
	filler.Fill(&newest)
	filler.Fill(&oldest)
	newest.AuditID, oldest.AuditID = "new", "old"
	newest.ClusterID, oldest.ClusterID = testClusterID, testClusterID
	newest.Stage, oldest.Stage = auditv1.StageResponseComplete, auditv1.StageResponseComplete
	newest.Outcome, oldest.Outcome = audit.OutcomeAccepted, audit.OutcomeAccepted
	newest.ClientHint, oldest.ClientHint = audit.ClientHintKubectl, audit.ClientHintUnknown
	newest.RequestedAt, oldest.RequestedAt = now, now.Add(-time.Minute)

	handler := newTestHandler(testReader{list: func(query auditsvc.Query) ([]audit.AccessEvent, error) {
		if query.Limit != 2 || query.Actor != "alice" || query.ClusterID != "demo" ||
			query.Namespace != "default" || query.Outcome != audit.OutcomeAccepted || query.Verb != "get" {
			t.Fatalf("unexpected query: %+v", query)
		}
		if query.After == nil {
			return []audit.AccessEvent{newest, oldest}, nil
		}
		if *query.After != auditsvc.KeyOf(newest) {
			t.Fatalf("unexpected pagination key: %+v", query.After)
		}
		return []audit.AccessEvent{oldest}, nil
	}}, testRuntimeStore{})

	const query = "/v1/events?cluster_id=demo&actor=alice&namespace=default&outcome=accepted&verb=get&limit=1"
	first := getPage(t, handler, query)
	if len(first.Items) != 1 || first.Items[0].AuditID != "new" || first.NextCursor == "" {
		t.Fatalf("unexpected first page: %+v", first)
	}

	second := getPage(t, handler, query+"&cursor="+first.NextCursor)
	if len(second.Items) != 1 || second.Items[0].AuditID != "old" || second.NextCursor != "" {
		t.Fatalf("unexpected second page: %+v", second)
	}

	empty := getPage(t, newTestHandler(testReader{}, testRuntimeStore{}), "/v1/events")
	if empty.Items == nil || len(empty.Items) != 0 || empty.NextCursor != "" {
		t.Fatalf("unexpected empty page: %+v", empty)
	}
}

func TestEventsHTTPRouting(t *testing.T) {
	unavailable := testReader{err: errors.New("database connection failed")}
	tests := []struct {
		method string
		path   string
		status int
		store  testReader
	}{
		{http.MethodGet, "/healthz", http.StatusOK, unavailable},
		{http.MethodGet, "/readyz", http.StatusOK, testReader{}},
		{http.MethodGet, "/readyz", http.StatusServiceUnavailable, unavailable},
		{http.MethodGet, "/v1/events", http.StatusServiceUnavailable, unavailable},
		{http.MethodHead, "/healthz", http.StatusOK, testReader{}},
		{http.MethodHead, "/v1/events", http.StatusOK, testReader{}},
		{http.MethodGet, "/v1/missing", http.StatusNotFound, testReader{}},
		{http.MethodGet, "/v1/events?limit=501", http.StatusBadRequest, testReader{}},
		{http.MethodGet, "/v1/events?outcome=invalid", http.StatusBadRequest, testReader{}},
		{http.MethodGet, "/v1/runtime/events?type=invalid", http.StatusBadRequest, testReader{}},
		{http.MethodGet, "/v1/events?cursor=-1", http.StatusBadRequest, testReader{}},
		{http.MethodGet, "/v1/events?cursor=abc", http.StatusBadRequest, testReader{}},
		{http.MethodPost, "/v1/events", http.StatusMethodNotAllowed, testReader{}},
	}

	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			response := httptest.NewRecorder()
			request := httptest.NewRequest(tt.method, tt.path, nil)
			newTestHandler(tt.store, testRuntimeStore{}).ServeHTTP(response, request)
			if response.Code != tt.status {
				t.Fatalf("status = %d, want %d", response.Code, tt.status)
			}
		})
	}
}

func getPage(t *testing.T, handler http.Handler, path string) httpx.EventPage[audit.AccessEvent] {
	t.Helper()
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status = %d, content type = %q", response.Code, response.Header().Get("Content-Type"))
	}

	var result httpx.EventPage[audit.AccessEvent]
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	body := response.Body.String()
	if len(result.Items) > 0 && !strings.Contains(body, `"auditId":`) {
		t.Fatalf("auditId is missing from response: %s", body)
	}
	if result.NextCursor != "" && !strings.Contains(body, `"nextCursor":`) {
		t.Fatalf("nextCursor is missing from response: %s", body)
	}

	return result
}

func TestAuditWebhook(t *testing.T) {
	filler := randfill.NewWithSeed(1)
	requested := time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC)
	event := testpayload.NewAuditEvent(filler, "event", requested, requested.Add(530_865*time.Microsecond))
	event.User.Username = "alice"
	event.ResponseStatus = &metav1.Status{Code: http.StatusOK}
	payload := testpayload.Audit(t, event)

	tests := []struct {
		name      string
		body      string
		insertErr error
		want      int
	}{
		{"success", payload, nil, http.StatusNoContent},
		{"storage failure", payload, errors.New("ClickHouse unavailable"), http.StatusServiceUnavailable},
		{"invalid payload", "invalid", nil, http.StatusBadRequest},
		{"oversized payload", strings.Repeat(" ", httpx.MaxWebhookBytes+1), nil, http.StatusRequestEntityTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			handler := newTestHandler(testReader{insert: func(records []audit.AccessEvent) error {
				calls++
				if len(records) != 1 || records[0].ClusterID != testClusterID ||
					records[0].Actor.Username != "alice" || records[0].Outcome != audit.OutcomeAccepted {
					t.Fatalf("unexpected records: %+v", records)
				}
				return tt.insertErr
			}}, testRuntimeStore{})

			request := httptest.NewRequest(http.MethodPost, "/v1/ingest/kubernetes-audit", strings.NewReader(tt.body))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != tt.want {
				t.Fatalf("status = %d, want %d", response.Code, tt.want)
			}
			if expected := tt.want == http.StatusNoContent || tt.want == http.StatusServiceUnavailable; (calls == 1) != expected {
				t.Fatalf("unexpected insert calls: %d", calls)
			}
		})
	}
}
