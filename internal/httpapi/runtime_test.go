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

	"github.com/cilium/tetragon/api/v1/tetragon"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/process"
	processhandler "cargowatch/internal/event/process/handler"
	runtimeparser "cargowatch/internal/event/process/tetragon"
	"cargowatch/internal/httpx"
	"cargowatch/internal/testpayload"
)

type testRuntimeStore struct {
	insert func([]process.Event) error
}

func (store testRuntimeStore) InsertRuntime(_ context.Context, _ string, records []process.Event) error {
	if store.insert != nil {
		return store.insert(records)
	}
	return nil
}

func (testRuntimeStore) ListRuntime(context.Context, process.Query) ([]process.Event, error) {
	return nil, nil
}

func TestRuntimeWebhook(t *testing.T) {
	at := time.Date(2026, 11, 21, 15, 1, 0, 0, time.UTC)
	filler := randfill.NewWithSeed(1)
	source := testpayload.NewProcess(filler, "one", &tetragon.Pod{Name: "app", Namespace: "demo"})
	source.Uid = wrapperspb.UInt32(0)
	payload := testpayload.Tetragon(t, testpayload.ProcessExec("node-a", at, source))

	tests := []struct {
		name    string
		payload string
		failure error
		status  int
		calls   int
	}{
		{
			name:    "success",
			payload: payload,
			failure: nil,
			status:  http.StatusNoContent,
			calls:   1,
		},
		{
			name:    "storage unavailable",
			payload: payload,
			failure: errors.New("offline"),
			status:  http.StatusServiceUnavailable,
			calls:   1,
		},
		{
			name:    "invalid second event",
			payload: payload + "\n{",
			failure: nil,
			status:  http.StatusOK,
			calls:   1,
		},
		{
			name:    "all events invalid",
			payload: "{",
			status:  http.StatusBadRequest,
		},
		{
			name:    "oversize empty input",
			payload: strings.Repeat(" ", httpx.MaxWebhookBytes+1),
			failure: nil,
			status:  http.StatusRequestEntityTooLarge,
			calls:   0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			store := testRuntimeStore{insert: func(records []process.Event) error {
				calls++
				if len(records) != 1 || records[0].ClusterID != testClusterID || records[0].ExecID != "one" ||
					records[0].UID == nil || *records[0].UID != 0 {
					t.Fatalf("unexpected records: %+v", records)
				}
				return tt.failure
			}}

			handler := newTestHandler(testReader{}, store)
			request := httptest.NewRequest(http.MethodPost, "/v1/ingest/"+testClusterID+"/tetragon", strings.NewReader(tt.payload))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != tt.status || calls != tt.calls {
				t.Fatalf("status = %d, writes = %d, want %d and %d", response.Code, calls, tt.status, tt.calls)
			}
			if tt.status == http.StatusOK || tt.status == http.StatusBadRequest {
				var result processhandler.IngestResponse
				if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
					t.Fatal(err)
				}
				wantLine := tt.calls + 1
				if result.Accepted != tt.calls || len(result.Rejected) != 1 || result.Rejected[0] != (runtimeparser.Rejection{
					Line: wantLine, Reason: runtimeparser.InvalidEncoding,
				}) {
					t.Fatalf("unexpected ingestion result: %+v", result)
				}
			}
		})
	}
}
