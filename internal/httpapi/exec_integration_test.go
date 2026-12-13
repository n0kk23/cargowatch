//go:build integration

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/flow"
	processevent "cargowatch/internal/event/process"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/testpayload"
)

func verifyExecCorrelation(t *testing.T, handler http.Handler, db *eventstore.ClickHouse, clusterID string) {
	t.Helper()
	send := func(path, payload string) {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload)))
		if response.Code != http.StatusNoContent {
			t.Fatalf("ingest %s: status = %d, body = %q", path, response.Code, response.Body)
		}
	}
	read := func(id string) exec.Result {
		response := httptest.NewRecorder()
		path := testAPIPath + "/events/" + id + "/runtime?cluster_id=" + url.QueryEscape(clusterID)
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("match status = %d, body = %q", response.Code, response.Body)
		}

		var result exec.Result
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}

	filler := randfill.NewWithSeed(1)
	requested := time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC)
	sendAudit := func(id types.UID, stage auditv1.Stage, status int32, received, observed time.Time) {
		t.Helper()
		event := testpayload.NewAuditEvent(filler, id, received, observed)
		event.Stage = stage
		event.Verb = "create"
		event.RequestURI = "/api/v1/namespaces/demo/pods/exec-test/exec?container=worker&command=discard-me"
		event.ObjectRef = &auditv1.ObjectReference{
			Resource:    "pods",
			Subresource: "exec",
			Namespace:   "demo",
			Name:        "exec-test",
			UID:         "pod-uid",
		}
		event.ResponseStatus = &metav1.Status{Code: status}
		payload := testpayload.Audit(t, event)
		send("/v1/ingest/"+testClusterID+"/kubernetes-audit", payload)
	}
	process := func(at time.Time, id, podUID, container string) *tetragon.GetEventsResponse {
		pod := &tetragon.Pod{
			Name:      "exec-test",
			Uid:       podUID,
			Namespace: "demo",
			Container: &tetragon.Container{Name: container},
		}
		process := testpayload.NewProcess(filler, id, pod)
		return testpayload.ProcessExec("worker-a", at, process)
	}

	sendAudit("first-exec", auditv1.StageResponseStarted, http.StatusSwitchingProtocols, requested, requested.Add(time.Second))
	sendAudit("first-exec", auditv1.StageResponseComplete, http.StatusSwitchingProtocols, requested, requested.Add(4*time.Second))
	sendAudit("forbidden-exec", auditv1.StageResponseComplete, http.StatusForbidden, requested, requested.Add(4*time.Second))
	sendAudit("earlier-exec", auditv1.StageResponseStarted, http.StatusSwitchingProtocols, requested.Add(-4*time.Second), requested.Add(-3*time.Second))
	withoutFlows := read("first-exec")
	if result := withoutFlows; result.State != exec.StateNoMatch || len(result.Candidates) != 0 {
		t.Fatalf("unexpected no-match result: %+v", result)
	} else if result.Audit.AuditID != "first-exec" || result.Audit.Stage != auditv1.StageResponseComplete ||
		result.Audit.ExecContainer != "worker" || result.Window == nil || !result.Window.Through.Equal(requested.Add(5*time.Second)) {
		t.Fatalf("unexpected audit context or match window: %+v", result)
	}
	if network := withoutFlows.Network; network == nil || network.Flows == nil || len(network.Flows) != 0 || network.Truncated {
		t.Fatalf("unexpected empty network context: %+v", network)
	}
	verifyExecNetwork(t, clusterID, withoutFlows.Window, read, db)

	if result := read("forbidden-exec"); result.State != exec.StateNotApplicable || len(result.Candidates) != 0 ||
		result.Audit.StatusCode != http.StatusForbidden || result.Window != nil || result.Network != nil {
		t.Fatalf("unexpected denied result: %+v", result)
	}

	at := requested.Add(time.Second)
	send("/v1/ingest/"+testClusterID+"/tetragon", testpayload.Tetragon(t,
		process(at, "match", "pod-uid", "worker"),
		process(at, "other-container", "pod-uid", "sidecar"),
		process(at, "replaced-pod", "old-uid", "worker"),
		process(requested.Add(6*time.Second), "after-response", "pod-uid", "worker"),
	))
	if result := read("first-exec"); result.State != exec.StateAmbiguous || result.Reason != exec.ReasonOverlappingExecRequests || len(result.Candidates) != 1 {
		t.Fatalf("unexpected result before the earlier request's completion arrived: %+v", result)
	}

	sendAudit("earlier-exec", auditv1.StageResponseComplete, http.StatusSwitchingProtocols, requested.Add(-4*time.Second), requested.Add(-2*time.Second))
	if result := read("first-exec"); result.State != exec.StatePossible || len(result.Candidates) != 1 || result.Candidates[0].ExecID != "match" {
		t.Fatalf("unexpected single match after both requests completed: %+v", result)
	}

	exit := func(node string, when time.Time, status uint32) *tetragon.GetEventsResponse {
		record := process(when, "match", "pod-uid", "worker")
		record.NodeName = node
		record.Event = &tetragon.GetEventsResponse_ProcessExit{
			ProcessExit: &tetragon.ProcessExit{Process: record.GetProcessExec().GetProcess(), Status: status},
		}
		return record
	}
	exitedAt := requested.Add(time.Minute)
	send("/v1/ingest/"+testClusterID+"/tetragon", testpayload.Tetragon(t,
		exit("worker-a", at.Add(-time.Second), 7),
		exit("worker-b", exitedAt, 7),
		exit("worker-a", exitedAt, 0),
	))
	if result := read("first-exec"); len(result.Exits) != 1 || result.Exits[0].Type != processevent.Exit ||
		result.Exits[0].Node != "worker-a" || result.Exits[0].ExecID != "match" || !result.Exits[0].OccurredAt.Equal(exitedAt) ||
		result.Exits[0].ExitStatus == nil || *result.Exits[0].ExitStatus != 0 {
		t.Fatalf("unexpected exit evidence: %+v", result.Exits)
	}

	sendAudit("parallel-exec", auditv1.StageResponseComplete, http.StatusSwitchingProtocols, requested, requested.Add(4*time.Second))
	if result := read("first-exec"); result.State != exec.StateAmbiguous || result.Reason != exec.ReasonOverlappingExecRequests || len(result.Candidates) != 1 {
		t.Fatalf("unexpected overlapping request result: %+v", result)
	}

	send("/v1/ingest/"+testClusterID+"/tetragon", testpayload.Tetragon(t, process(at, "second-process", "pod-uid", "worker")))
	if result := read("first-exec"); result.State != exec.StateAmbiguous || result.Reason != exec.ReasonMultipleProcessesInWindow || len(result.Candidates) != 2 {
		t.Fatalf("unexpected multiple match result: %+v", result)
	}
}

func verifyExecNetwork(t *testing.T, clusterID string, window *exec.SearchWindow, read func(string) exec.Result, db *eventstore.ClickHouse) {
	t.Helper()

	pod := flow.Endpoint{Namespace: "demo", PodName: "exec-test", IP: netip.MustParseAddr("192.0.2.1")}
	peer := flow.Endpoint{Namespace: "other", PodName: "peer", IP: netip.MustParseAddr("192.0.2.2")}
	newFlow := func(suffix string, at time.Time, source, destination flow.Endpoint) flow.Event {
		return flow.Event{ClusterID: clusterID, Observation: flow.Observation{
			ID:          "00000000-0000-4000-8000-00000000010" + suffix,
			ObservedAt:  at,
			Node:        "worker-a",
			Protocol:    flow.TCP,
			Verdict:     flow.Forwarded,
			Source:      source,
			Destination: destination,
		}}
	}

	inbound := newFlow("1", window.Through, peer, pod)
	outbound := newFlow("2", window.From.Add(time.Second), pod, peer)
	foreign := newFlow("3", window.Through, pod, peer)
	foreign.ClusterID = "00000000-0000-0000-0000-000000000012"
	splitTarget := newFlow("4", window.Through, pod, peer)
	splitTarget.Source.PodName = peer.PodName
	splitTarget.Destination.PodName = pod.PodName
	tooEarly := newFlow("5", window.From.Add(-time.Microsecond), pod, peer)
	tooLate := newFlow("6", window.Through.Add(time.Microsecond), pod, peer)

	if err := db.InsertFlows(t.Context(), []flow.Event{inbound, outbound, foreign, splitTarget, tooEarly, tooLate}); err != nil {
		t.Fatal(err)
	}
	result := read("first-exec")
	if network := result.Network; result.State != exec.StateNoMatch || network == nil ||
		len(network.Flows) != execNetworkFlowLimit || network.Truncated ||
		network.Flows[0].ID != inbound.ID || network.Flows[1].ID != outbound.ID {
		t.Fatalf("unexpected network context without a process match: %+v", result)
	}

	firstInWindow := newFlow("7", window.From, pod, peer)
	if err := db.InsertFlows(t.Context(), []flow.Event{firstInWindow}); err != nil {
		t.Fatal(err)
	}
	if network := read("first-exec").Network; network == nil || len(network.Flows) != execNetworkFlowLimit || !network.Truncated ||
		network.Flows[0].ID != inbound.ID || network.Flows[1].ID != outbound.ID {
		t.Fatalf("unexpected truncated network context: %+v", network)
	}
}
