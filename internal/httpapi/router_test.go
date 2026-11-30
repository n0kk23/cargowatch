package httpapi

import (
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
		ExecMatcher: execservice.New(nil),
		CheckReady:  testReader{}.Check,
		Auth:        testAuthMiddleware{},
	})
	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/v1/events", http.StatusUnauthorized},
		{http.MethodHead, "/v1/events", http.StatusUnauthorized},
		{http.MethodGet, "/v1/runtime/events", http.StatusUnauthorized},
		{http.MethodGet, "/v1/events/request/runtime", http.StatusUnauthorized},
		{http.MethodPost, "/v1/ingest/kubernetes-audit", http.StatusForbidden},
		{http.MethodPost, "/v1/ingest/tetragon", http.StatusForbidden},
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
