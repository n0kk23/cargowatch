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
	"uuid"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	auditservice "cargowatch/internal/event/audit/service"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/httpx"
	"cargowatch/internal/testpayload"
)

const (
	testClusterID = "67f4ae76-e0f0-4bc7-86cd-cbd934820011"

	testAPIPath = "/v1"
)

func newTestHandler(auditStore testReader, runtimeStore processservice.Store) http.Handler {
	return New(Config{
		IsClusterEnabled: testIngestCluster,
		HTTPImportToken:  testImportToken,
		Audit:            auditservice.New(auditStore, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		Runtime:          processservice.New(runtimeStore, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		CheckReady:       auditStore.Check,
	})
}

type testReader struct {
	insert func([]audit.Event) error
	list   func(audit.Query) ([]audit.Event, error)
	err    error
}

func (store testReader) ListAudit(_ context.Context, query audit.Query) ([]audit.Event, error) {
	if store.list != nil {
		return store.list(query)
	}
	return nil, store.err
}

func (store testReader) InsertAudit(_ context.Context, records []audit.Event) error {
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
	var newest, oldest audit.Event
	filler.Fill(&newest)
	filler.Fill(&oldest)
	newest.AuditID, oldest.AuditID = "new", "old"
	newest.ClusterID, oldest.ClusterID = testClusterID, testClusterID
	newest.Stage, oldest.Stage = auditv1.StageResponseComplete, auditv1.StageResponseComplete
	newest.Outcome, oldest.Outcome = audit.OutcomeAccepted, audit.OutcomeAccepted
	newest.ClientHint, oldest.ClientHint = "kubectl", "unknown"
	newest.RequestedAt, oldest.RequestedAt = now, now.Add(-time.Minute)

	handler := newTestHandler(testReader{list: func(query audit.Query) ([]audit.Event, error) {
		if query.Limit != 2 || query.Actor != "alice" || query.ClusterID != testClusterID ||
			query.Namespace != "default" || query.Outcome != audit.OutcomeAccepted || query.Verb != "get" {
			t.Fatalf("unexpected query: %+v", query)
		}
		if query.After == nil {
			return []audit.Event{newest, oldest}, nil
		}
		if *query.After != newest.CursorKey() {
			t.Fatalf("unexpected pagination key: %+v", query.After)
		}
		return []audit.Event{oldest}, nil
	}}, testRuntimeStore{})

	const query = testAPIPath + "/events?cluster_id=" + testClusterID + "&actor=alice&namespace=default&outcome=accepted&verb=get&limit=1"
	first := getPage(t, handler, query)
	if len(first.Items) != 1 || first.Items[0].AuditID != "new" || first.NextCursor == "" {
		t.Fatalf("unexpected first page: %+v", first)
	}

	second := getPage(t, handler, query+"&cursor="+first.NextCursor)
	if len(second.Items) != 1 || second.Items[0].AuditID != "old" || second.NextCursor != "" {
		t.Fatalf("unexpected second page: %+v", second)
	}

	empty := getPage(t, newTestHandler(testReader{}, testRuntimeStore{}), testAPIPath+"/events?cluster_id="+testClusterID)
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
		{
			method: http.MethodGet,
			path:   "/healthz",
			status: http.StatusOK,
			store:  unavailable,
		},
		{
			method: http.MethodGet,
			path:   "/readyz",
			status: http.StatusOK,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   "/readyz",
			status: http.StatusServiceUnavailable,
			store:  unavailable,
		},
		{
			method: http.MethodGet,
			path:   testAPIPath + "/events?cluster_id=" + testClusterID,
			status: http.StatusServiceUnavailable,
			store:  unavailable,
		},
		{
			method: http.MethodHead,
			path:   "/healthz",
			status: http.StatusOK,
			store:  testReader{},
		},
		{
			method: http.MethodHead,
			path:   testAPIPath + "/events?cluster_id=" + testClusterID,
			status: http.StatusOK,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   "/v1/missing",
			status: http.StatusNotFound,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   testAPIPath + "/events?cluster_id=" + testClusterID + "&limit=501",
			status: http.StatusBadRequest,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   testAPIPath + "/events?cluster_id=" + testClusterID + "&outcome=invalid",
			status: http.StatusBadRequest,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   testAPIPath + "/runtime/events?cluster_id=" + testClusterID + "&type=invalid",
			status: http.StatusBadRequest,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   testAPIPath + "/events?cluster_id=" + testClusterID + "&cursor=-1",
			status: http.StatusBadRequest,
			store:  testReader{},
		},
		{
			method: http.MethodGet,
			path:   testAPIPath + "/events?cluster_id=" + testClusterID + "&cursor=abc",
			status: http.StatusBadRequest,
			store:  testReader{},
		},
		{
			method: http.MethodPost,
			path:   testAPIPath + "/events",
			status: http.StatusMethodNotAllowed,
			store:  testReader{},
		},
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

func getPage(t *testing.T, handler http.Handler, path string) httpx.EventPage[audit.Event] {
	t.Helper()
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status = %d, content type = %q", response.Code, response.Header().Get("Content-Type"))
	}

	var result httpx.EventPage[audit.Event]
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
		{
			name:      "success",
			body:      payload,
			insertErr: nil,
			want:      http.StatusNoContent,
		},
		{
			name:      "storage failure",
			body:      payload,
			insertErr: errors.New("ClickHouse unavailable"),
			want:      http.StatusServiceUnavailable,
		},
		{
			name:      "invalid payload",
			body:      "invalid",
			insertErr: nil,
			want:      http.StatusBadRequest,
		},
		{
			name:      "oversized payload",
			body:      strings.Repeat(" ", httpx.MaxWebhookBytes+1),
			insertErr: nil,
			want:      http.StatusRequestEntityTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			handler := newTestHandler(testReader{insert: func(records []audit.Event) error {
				calls++
				if len(records) != 1 || records[0].ClusterID != testClusterID ||
					records[0].Actor.Username != "alice" || records[0].Outcome != audit.OutcomeAccepted {
					t.Fatalf("unexpected records: %+v", records)
				}
				return tt.insertErr
			}}, testRuntimeStore{})

			request := newImportRequest("/v1/ingest/"+testClusterID+"/kubernetes-audit", strings.NewReader(tt.body))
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

func testIngestCluster(_ context.Context, id uuid.UUID) (bool, error) {
	return id.String() == testClusterID, nil
}
