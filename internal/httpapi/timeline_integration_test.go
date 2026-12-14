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
	"uuid"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/timeline"
	timelineservice "cargowatch/internal/event/timeline/service"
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

	security := podsecurity.Event{
		ClusterID: uuid.MustParse(clusterID),
		ID:        uuid.MustParse("00000000-0000-4000-8000-000000000302"),
		Observation: podsecurity.Observation{
			Namespace:  namespace,
			Pod:        pod,
			PodUID:     "timeline-pod-uid",
			ObservedAt: when,
			Initial:    true,
			Added:      []podsecurity.Finding{{Field: podsecurity.HostPID}},
		},
	}
	otherPod := security
	otherPod.ID = uuid.MustParse("00000000-0000-4000-8000-000000000303")
	otherPod.Pod = "other-pod"
	foreignSecurity := security
	foreignSecurity.ClusterID = uuid.MustParse(foreign.ClusterID)
	for _, record := range []podsecurity.Event{security, otherPod, foreignSecurity} {
		if err := db.InsertPodSecurity(t.Context(), record); err != nil {
			t.Fatal(err)
		}
	}

	params := url.Values{"cluster_id": {clusterID}, "from": {when.Format(time.RFC3339)}, "through": {when.Format(time.RFC3339)}, "limit": {"1"}}
	expected := []detection.Source{detection.Tetragon, detection.PodSecurity, detection.KubernetesAudit, detection.Hubble}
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
			source == detection.PodSecurity && (item.PodSecurity == nil || item.PodSecurity.ID != security.ID ||
				item.PodSecurity.PodUID != security.PodUID || !item.PodSecurity.Initial) ||
			source == detection.Hubble && (item.Flow == nil || item.Flow.ID != traffic.ID) {
			t.Fatalf("unexpected timeline evidence: %+v", item)
		}
		params.Set("cursor", page.NextCursor)
	}

	sameNamespace := traffic
	sameNamespace.ID = "00000000-0000-4000-8000-000000000304"
	sameNamespace.Source.Namespace = namespace
	if err := db.InsertFlows(t.Context(), []flow.Event{sameNamespace}); err != nil {
		t.Fatal(err)
	}
	params.Del("cursor")
	const limit = "10"
	params.Set("limit", limit)
	response := httptest.NewRecorder()
	path := testAPIPath + "/pods/" + namespace + "/" + pod + "/timeline?" + params.Encode()
	cluster := uuid.MustParse(clusterID)
	sessions := &testSessions{active: true, grants: []account.Grant{{Role: account.ClusterReader, ClusterID: &cluster, Namespace: namespace}}}
	scopedHandler := New(Config{
		Accounts:            accounthandler.New(nil, sessions, false),
		PodTimeline:         timelineservice.New(db, event.DefaultReadTimeout),
		PodHistoryMaxWindow: time.Hour,
	})
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	request.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
	scopedHandler.ServeHTTP(response, request)
	var page httpx.EventPage[timeline.Event]
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &page) != nil ||
		len(page.Items) != len(expected) || page.Items[len(page.Items)-1].Flow == nil ||
		page.Items[len(page.Items)-1].Flow.ID != sameNamespace.ID {
		t.Fatalf("scoped timeline: status = %d, body = %s", response.Code, response.Body)
	}
}
