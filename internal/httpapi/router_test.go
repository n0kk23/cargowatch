package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"

	execservice "cargowatch/internal/event/exec/service"
)

type testAuthMiddleware struct{}

func (testAuthMiddleware) ProtectRead(http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
}

func (testAuthMiddleware) ProtectIngest(http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})
}

func TestAuthMiddlewareRoutes(t *testing.T) {
	handler := New(Config{
		IsClusterEnabled: testIngestCluster,
		ExecMatcher:      execservice.New(nil, 1),
		CheckReady:       testReader{}.Check,
		Auth:             testAuthMiddleware{},
	})
	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, testAPIPath + "/events", http.StatusUnauthorized},
		{http.MethodHead, testAPIPath + "/events", http.StatusUnauthorized},
		{http.MethodGet, testAPIPath + "/runtime/events", http.StatusUnauthorized},
		{http.MethodGet, testAPIPath + "/events/request/runtime", http.StatusUnauthorized},
		{http.MethodPost, "/v1/ingest/" + testClusterID + "/kubernetes-audit", http.StatusForbidden},
		{http.MethodPost, "/v1/ingest/" + testClusterID + "/tetragon", http.StatusForbidden},
		{http.MethodGet, "/healthz", http.StatusOK},
		{http.MethodGet, "/readyz", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(tt.method, tt.path, nil))
			if response.Code != tt.want {
				t.Fatalf("status = %d, want %d", response.Code, tt.want)
			}
		})
	}
}

func TestIngestRequiresEnabledCluster(t *testing.T) {
	const unavailableID = "67f4ae76-e0f0-4bc7-86cd-cbd934820012"
	for _, tc := range []struct {
		clusterID string
		status    int
		wantCheck bool
	}{
		{"invalid", http.StatusNotFound, false},
		{uuid.Nil().String(), http.StatusNotFound, false},
		{strings.ToUpper(testClusterID), http.StatusNotFound, false},
		{testClusterID, http.StatusNotFound, true},
		{unavailableID, http.StatusServiceUnavailable, true},
	} {
		t.Run(tc.clusterID, func(t *testing.T) {
			checked := false
			handler := New(Config{IsClusterEnabled: func(_ context.Context, id uuid.UUID) (bool, error) {
				checked = true
				if id.String() != tc.clusterID {
					t.Errorf("checked cluster %s, want %s", id, tc.clusterID)
				}
				if id.String() == unavailableID {
					return false, errors.New("database unavailable")
				}
				return false, nil
			}})
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/ingest/"+tc.clusterID+"/kubernetes-audit", nil))
			if response.Code != tc.status {
				t.Errorf("status = %d, want %d", response.Code, tc.status)
			}
			if checked != tc.wantCheck {
				t.Errorf("checked cluster registry = %t, want %t", checked, tc.wantCheck)
			}
		})
	}
}
