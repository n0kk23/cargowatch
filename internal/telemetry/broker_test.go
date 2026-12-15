package telemetry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLagScrapeDistinguishesUnavailableFromEmpty(t *testing.T) {
	var readErr error
	metrics := New("nats")
	handler := metrics.Handler(func(context.Context) (float64, error) { return 0, readErr }, time.Second)

	for _, test := range []struct {
		name      string
		readErr   error
		available string
		wantLag   bool
	}{
		{name: "empty queue", available: `cargowatch_broker_lag_available{broker="nats"} 1`, wantLag: true},
		{name: "unavailable queue", readErr: errors.New("broker unavailable"), available: `cargowatch_broker_lag_available{broker="nats"} 0`},
	} {
		t.Run(test.name, func(t *testing.T) {
			readErr = test.readErr
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if response.Code != http.StatusOK {
				t.Fatalf("scrape status = %d, want %d", response.Code, http.StatusOK)
			}
			body := response.Body.String()
			if !strings.Contains(body, test.available) {
				t.Fatalf("scrape missing %q", test.available)
			}
			if got := strings.Contains(body, `cargowatch_broker_lag_batches{broker="nats"} 0`); got != test.wantLag {
				t.Fatalf("scrape contains zero lag = %v, want %v", got, test.wantLag)
			}
		})
	}
}
