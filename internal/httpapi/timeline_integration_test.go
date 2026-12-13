//go:build integration

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"testing"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/timeline"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpx"
)

func verifyPodTimeline(t *testing.T, handler http.Handler, db *eventstore.ClickHouse, clusterID string) {
	t.Helper()
	const namespace, pod = "timeline", "app"
	when := time.Date(2026, time.December, 9, 9, 0, 0, 0, time.UTC)
	access := audit.Event{
		ClusterID:   clusterID,
		AuditID:     "timeline-audit",
		Stage:       auditv1.StageResponseComplete,
		RequestedAt: when,
		ObservedAt:  when,
		Target:      &audit.Resource{Resource: "pods", Namespace: namespace, Name: pod},
	}
	otherResource := access
	otherResource.AuditID = "timeline-service"
	otherResource.Target = &audit.Resource{Resource: "services", Namespace: namespace, Name: pod}
	if err := db.InsertAudit(t.Context(), []audit.Event{access, otherResource}); err != nil {
		t.Fatal(err)
	}
	runtime := process.Event{
		ClusterID:  clusterID,
		OccurredAt: when,
		Node:       "worker",
		Namespace:  namespace,
		Pod:        pod,
		ExecID:     "timeline-process",
		Type:       process.Exec,
	}
	foreign := runtime
	foreign.ClusterID = "00000000-0000-0000-0000-000000000312"
	if err := db.InsertRuntime(t.Context(), []process.Event{runtime, foreign}); err != nil {
		t.Fatal(err)
	}
	traffic := flow.Event{ClusterID: clusterID, Observation: flow.Observation{
		ID:          "00000000-0000-4000-8000-000000000301",
		ObservedAt:  when,
		Node:        "worker",
		Source:      flow.Endpoint{IP: netip.MustParseAddr("192.0.2.1")},
		Destination: flow.Endpoint{Namespace: namespace, PodName: pod, IP: netip.MustParseAddr("192.0.2.2")},
		Protocol:    flow.TCP,
		Verdict:     flow.Forwarded,
	}}
	if err := db.InsertFlows(t.Context(), []flow.Event{traffic}); err != nil {
		t.Fatal(err)
	}

	params := url.Values{"cluster_id": {clusterID}, "from": {when.Format(time.RFC3339)}, "through": {when.Format(time.RFC3339)}, "limit": {"1"}}
	expected := []detection.Source{detection.Tetragon, detection.KubernetesAudit, detection.Hubble}
	for i, source := range expected {
		response := httptest.NewRecorder()
		path := testAPIPath + "/pods/" + namespace + "/" + pod + "/timeline?" + params.Encode()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		var page httpx.EventPage[timeline.Event]
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &page) != nil ||
			len(page.Items) != 1 || page.Items[0].Source != source || (page.NextCursor == "") != (i == len(expected)-1) {
			t.Fatalf("timeline source %s: status = %d, body = %s", source, response.Code, response.Body)
		}
		item := page.Items[0]
		if !item.OccurredAt.Equal(when) ||
			source == detection.KubernetesAudit && (item.Audit == nil || item.Audit.AuditID != access.AuditID) ||
			source == detection.Tetragon && (item.Process == nil || item.Process.ClusterID != clusterID || item.Process.ExecID != runtime.ExecID) ||
			source == detection.Hubble && (item.Flow == nil || item.Flow.ID != traffic.ID) {
			t.Fatalf("unexpected timeline evidence: %+v", item)
		}
		params.Set("cursor", page.NextCursor)
	}
}
