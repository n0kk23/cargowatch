package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service/runtimesvc"
	"cargowatch/internal/testpayload"
)

type testRuntimeStore struct {
	insert func([]runtimeevent.ProcessEvent) error
}

func (store testRuntimeStore) InsertRuntime(_ context.Context, records []runtimeevent.ProcessEvent) error {
	if store.insert != nil {
		return store.insert(records)
	}
	return nil
}

func (testRuntimeStore) ListRuntime(context.Context, runtimesvc.Query) ([]runtimeevent.ProcessEvent, error) {
	return nil, nil
}

func TestRuntimeWebhook(t *testing.T) {
	at := time.Date(2026, 11, 21, 15, 1, 0, 0, time.UTC)
	filler := randfill.NewWithSeed(1)
	process := testpayload.NewProcess(filler, "one", &tetragon.Pod{Name: "app", Namespace: "demo"})
	process.Uid = wrapperspb.UInt32(0)
	payload := testpayload.Tetragon(t, testpayload.ProcessExec("node-a", at, process))

	tests := []struct {
		name    string
		payload string
		failure error
		status  int
		calls   int
	}{
		{"success", payload, nil, http.StatusNoContent, 1},
		{"storage unavailable", payload, errors.New("offline"), http.StatusServiceUnavailable, 1},
		{"invalid second event", payload + "\n{", nil, http.StatusBadRequest, 0},
		{"oversize empty input", strings.Repeat(" ", httpx.MaxWebhookBytes+1), nil, http.StatusRequestEntityTooLarge, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			store := testRuntimeStore{insert: func(records []runtimeevent.ProcessEvent) error {
				calls++
				if len(records) != 1 || records[0].ClusterID != testClusterID || records[0].ExecID != "one" ||
					records[0].UID == nil || *records[0].UID != 0 {
					t.Fatalf("unexpected records: %+v", records)
				}
				return tt.failure
			}}

			handler := newTestHandler(testReader{}, store)
			request := httptest.NewRequest(http.MethodPost, "/v1/ingest/tetragon", strings.NewReader(tt.payload))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != tt.status || calls != tt.calls {
				t.Fatalf("status = %d, writes = %d, want %d and %d", response.Code, calls, tt.status, tt.calls)
			}
		})
	}
}
