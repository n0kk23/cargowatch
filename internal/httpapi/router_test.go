package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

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
		FindClusterOrganization: testIngestCluster,
		ExecMatcher:             execservice.New(nil),
		CheckReady:              testReader{}.Check,
		Auth:                    testAuthMiddleware{},
	})
	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, testOrganizationPath + "/events", http.StatusUnauthorized},
		{http.MethodHead, testOrganizationPath + "/events", http.StatusUnauthorized},
		{http.MethodGet, testOrganizationPath + "/runtime/events", http.StatusUnauthorized},
		{http.MethodGet, testOrganizationPath + "/events/request/runtime", http.StatusUnauthorized},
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
	handler := New(Config{FindClusterOrganization: func(_ context.Context, id string) (string, error) {
		if id == "unavailable" {
			return "", errors.New("database unavailable")
		}
		return "", nil
	}})
	for _, tc := range []struct {
		clusterID string
		status    int
	}{
		{"unknown", http.StatusNotFound},
		{"unavailable", http.StatusServiceUnavailable},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/ingest/"+tc.clusterID+"/kubernetes-audit", nil))
		if response.Code != tc.status {
			t.Errorf("cluster %s: status = %d, want %d", tc.clusterID, response.Code, tc.status)
		}
	}
}
