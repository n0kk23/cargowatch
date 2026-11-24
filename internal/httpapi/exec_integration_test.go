//go:build integration

package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"cargowatch/internal/service/execmatch"
)

func verifyExecCorrelation(t *testing.T, handler http.Handler, clusterID string) {
	t.Helper()
	send := func(path, payload string) {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload)))
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest %s: status = %d, body = %q", path, response.Code, response.Body)
		}
	}
	read := func(id string) execmatch.Result {
		response := httptest.NewRecorder()
		path := "/v1/events/" + id + "/runtime?cluster_id=" + url.QueryEscape(clusterID)
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("match status = %d, body = %q", response.Code, response.Body)
		}

		var result execmatch.Result
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}

	const auditPayload = `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[{
		"auditID":%q,"stage":"ResponseComplete","verb":"create",
		"requestReceivedTimestamp":"2026-12-03T15:00:00.000000Z","stageTimestamp":"2026-12-03T15:00:04.000000Z",
		"requestURI":"/api/v1/namespaces/demo/pods/exec-test/exec?container=worker&command=discard-me",
		"objectRef":{"resource":"pods","subresource":"exec","namespace":"demo","name":"exec-test","uid":"pod-uid"},
		"responseStatus":{"code":%d}}]}`
	const runtimePayload = `{"node_name":"worker-a","time":%q,"process_exec":{"process":{"exec_id":%q,"binary":"/bin/date","pod":{"name":"exec-test","uid":%q,"namespace":"demo","container":{"name":%q}}}}}`

	send("/v1/ingest/kubernetes-audit", fmt.Sprintf(auditPayload, "first-exec", 101))
	send("/v1/ingest/kubernetes-audit", fmt.Sprintf(auditPayload, "forbidden-exec", 403))
	if result := read("first-exec"); result.State != "no_match" || len(result.Candidates) != 0 {
		t.Fatalf("unexpected no-match result: %+v", result)
	}
	if result := read("forbidden-exec"); result.State != "not_applicable" || len(result.Candidates) != 0 {
		t.Fatalf("unexpected denied result: %+v", result)
	}

	at := "2026-12-03T15:00:01Z"
	send("/v1/ingest/tetragon", strings.Join([]string{
		fmt.Sprintf(runtimePayload, at, "match", "pod-uid", "worker"),
		fmt.Sprintf(runtimePayload, at, "other-container", "pod-uid", "sidecar"),
		fmt.Sprintf(runtimePayload, at, "replaced-pod", "old-uid", "worker"),
		fmt.Sprintf(runtimePayload, "2026-12-03T15:00:06Z", "after-response", "pod-uid", "worker"),
	}, "\n"))
	if result := read("first-exec"); result.State != "possible" || len(result.Candidates) != 1 || result.Candidates[0].ExecID != "match" {
		t.Fatalf("unexpected single match: %+v", result)
	}

	send("/v1/ingest/kubernetes-audit", fmt.Sprintf(auditPayload, "parallel-exec", 101))
	if result := read("first-exec"); result.State != "ambiguous" || result.Reason != "overlapping_exec_requests" || len(result.Candidates) != 1 {
		t.Fatalf("unexpected overlapping request result: %+v", result)
	}

	send("/v1/ingest/tetragon", fmt.Sprintf(runtimePayload, at, "second-process", "pod-uid", "worker"))
	if result := read("first-exec"); result.State != "ambiguous" || result.Reason != "multiple_processes_in_window" || len(result.Candidates) != 2 {
		t.Fatalf("unexpected multiple match result: %+v", result)
	}
}
