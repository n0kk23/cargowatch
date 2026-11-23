//go:build integration

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/service/execmatch"
	"cargowatch/internal/testpayload"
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

	requested := time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC)
	sendAudit := func(id types.UID, status int32) {
		t.Helper()
		payload := testpayload.Audit(t, auditv1.Event{
			AuditID: id, Stage: auditv1.StageResponseComplete, Verb: "create",
			RequestReceivedTimestamp: metav1.NewMicroTime(requested),
			StageTimestamp:           metav1.NewMicroTime(requested.Add(4 * time.Second)),
			RequestURI:               "/api/v1/namespaces/demo/pods/exec-test/exec?container=worker&command=discard-me",
			ObjectRef:                &auditv1.ObjectReference{Resource: "pods", Subresource: "exec", Namespace: "demo", Name: "exec-test", UID: "pod-uid"},
			ResponseStatus:           &metav1.Status{Code: status},
		})
		send("/v1/ingest/kubernetes-audit", payload)
	}
	process := func(at time.Time, id, podUID, container string) *tetragon.GetEventsResponse {
		return testpayload.ProcessExec("worker-a", at, &tetragon.Process{
			ExecId: id, Binary: "/bin/date",
			Pod: &tetragon.Pod{
				Name: "exec-test", Uid: podUID, Namespace: "demo",
				Container: &tetragon.Container{Name: container},
			},
		})
	}

	sendAudit("first-exec", http.StatusSwitchingProtocols)
	sendAudit("forbidden-exec", http.StatusForbidden)
	if result := read("first-exec"); result.State != "no_match" || len(result.Candidates) != 0 {
		t.Fatalf("unexpected no-match result: %+v", result)
	}
	if result := read("forbidden-exec"); result.State != "not_applicable" || len(result.Candidates) != 0 {
		t.Fatalf("unexpected denied result: %+v", result)
	}

	at := requested.Add(time.Second)
	send("/v1/ingest/tetragon", testpayload.Tetragon(t,
		process(at, "match", "pod-uid", "worker"),
		process(at, "other-container", "pod-uid", "sidecar"),
		process(at, "replaced-pod", "old-uid", "worker"),
		process(requested.Add(6*time.Second), "after-response", "pod-uid", "worker"),
	))
	if result := read("first-exec"); result.State != "possible" || len(result.Candidates) != 1 || result.Candidates[0].ExecID != "match" {
		t.Fatalf("unexpected single match: %+v", result)
	}

	sendAudit("parallel-exec", http.StatusSwitchingProtocols)
	if result := read("first-exec"); result.State != "ambiguous" || result.Reason != "overlapping_exec_requests" || len(result.Candidates) != 1 {
		t.Fatalf("unexpected overlapping request result: %+v", result)
	}

	send("/v1/ingest/tetragon", testpayload.Tetragon(t, process(at, "second-process", "pod-uid", "worker")))
	if result := read("first-exec"); result.State != "ambiguous" || result.Reason != "multiple_processes_in_window" || len(result.Candidates) != 2 {
		t.Fatalf("unexpected multiple match result: %+v", result)
	}
}
