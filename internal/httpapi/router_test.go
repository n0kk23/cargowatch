package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"

	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/event"
	execservice "cargowatch/internal/event/exec/service"
	"cargowatch/internal/secret"
)

const testHTTPImportToken = "integration-import-token-for-tests"

var testImportToken = secret.New(testHTTPImportToken)

func newImportRequest(path string, body io.Reader) *http.Request {
	request := httptest.NewRequest(http.MethodPost, path, body)
	request.Header.Set("Authorization", "Bearer "+testHTTPImportToken)
	return request
}

func TestAuthMiddlewareRoutes(t *testing.T) {
	handler := New(Config{
		IsClusterEnabled: testIngestCluster,
		ExecMatcher:      execservice.New(nil, 1, event.DefaultReadTimeout),
		CheckReady:       testReader{}.Check,
		Accounts:         accounthandler.New(nil, &testSessions{}, false),
		HTTPImportToken:  testImportToken,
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
		{http.MethodPost, "/v1/ingest/" + testClusterID + "/kubernetes-audit", http.StatusUnauthorized},
		{http.MethodPost, "/v1/ingest/" + testClusterID + "/tetragon", http.StatusUnauthorized},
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
			handler := New(Config{HTTPImportToken: testImportToken, IsClusterEnabled: func(_ context.Context, id uuid.UUID) (bool, error) {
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
			handler.ServeHTTP(response, newImportRequest("/v1/ingest/"+tc.clusterID+"/kubernetes-audit", nil))
			if response.Code != tc.status {
				t.Errorf("status = %d, want %d", response.Code, tc.status)
			}
			if checked != tc.wantCheck {
				t.Errorf("checked cluster registry = %t, want %t", checked, tc.wantCheck)
			}
		})
	}
}

func TestHTTPImportRequiresExplicitToken(t *testing.T) {
	path := "/v1/ingest/" + testClusterID + "/kubernetes-audit"
	for _, tc := range []struct {
		name   string
		token  secret.Secret
		header string
		want   int
	}{
		{name: "disabled", header: "Bearer " + testHTTPImportToken, want: http.StatusNotFound},
		{name: "missing", token: testImportToken, want: http.StatusUnauthorized},
		{name: "wrong", token: testImportToken, header: "Bearer wrong", want: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := New(Config{
				HTTPImportToken: tc.token,
				IsClusterEnabled: func(context.Context, uuid.UUID) (bool, error) {
					t.Error("registry consulted before token verification")
					return false, nil
				},
			})
			req := httptest.NewRequest(http.MethodPost, path, nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != tc.want {
				t.Errorf("status = %d, want %d", response.Code, tc.want)
			}
		})
	}
}
