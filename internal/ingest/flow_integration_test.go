//go:build integration

package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/httpx"
	ingestv1 "cargowatch/internal/ingest/v1"
)

const droppedFlowRule = "backend-drop"

func checkFlowPersistence(t *testing.T, ctx context.Context, stream jetstream.Stream, sender ingestv1.Ingest_StreamClient, handler http.Handler, first, second agentScope) {
	t.Helper()
	port := uint16(443)
	record := flow.Observation{
		ID:         "00000000-0000-4000-8000-000000000101",
		ObservedAt: time.Date(2026, time.December, 12, 12, 0, 0, 123456789, time.UTC),
		Node:       "cluster/worker",
		Protocol:   flow.TCP,
		Verdict:    flow.Dropped,
		DropReason: "POLICY_DENIED",
		Source:     flow.Endpoint{Namespace: "web", PodName: "client", IP: netip.MustParseAddr("192.0.2.1")},
		Destination: flow.Endpoint{
			Namespace: "backend",
			PodName:   "api",
			IP:        netip.MustParseAddr("192.0.2.2"),
			Port:      &port,
		},
	}
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	firstID := record.ID
	if err := encoder.Encode(record); err != nil {
		t.Fatal(err)
	}
	record.ID = "00000000-0000-4000-8000-000000000102"
	if err := encoder.Encode(record); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"00000000-0000-4000-8000-000000000201", "00000000-0000-4000-8000-000000000202"} {
		batch := &ingestv1.Batch{Id: id, Source: ingestv1.Source_SOURCE_CILIUM_HUBBLE, Payload: payload.Bytes()}
		checkReceipt(t, sender, batch, false)
		waitForStreamMessages(t, ctx, stream, 0)
	}

	read := func(scope agentScope, filters string) httpx.EventPage[flow.Event] {
		t.Helper()
		path := "/v1/network/flows?cluster_id=" + scope.cluster.String() + filters
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		var page httpx.EventPage[flow.Event]
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("flow response %d: %s", w.Code, w.Body)
		}
		return page
	}
	filters := "&namespace=backend&pod=api&protocol=" + string(flow.TCP) + "&verdict=" + string(flow.Dropped) + "&limit=1"
	page := read(first, filters)
	if len(page.Items) != 1 || page.NextCursor == "" {
		t.Fatalf("first flow page: %+v", page)
	}
	got := page.Items[0]
	if got.ID != record.ID || got.ClusterID != first.cluster.String() || got.Destination.Port == nil || *got.Destination.Port != port || !got.ObservedAt.Equal(record.ObservedAt) {
		t.Fatalf("unexpected flow: %+v", got)
	}
	next := read(first, filters+"&cursor="+url.QueryEscape(page.NextCursor))
	if len(next.Items) != 1 || next.Items[0].ID != firstID || next.NextCursor != "" {
		t.Fatalf("second flow page: %+v", next)
	}
	if len(read(second, "").Items) != 0 || len(read(first, "&namespace=web&pod=api").Items) != 0 {
		t.Fatal("flow escaped cluster or endpoint filters")
	}

	readAlerts := func(scope agentScope) []alert.Event {
		t.Helper()
		path := "/v1/alerts?cluster_id=" + scope.cluster.String() + "&rule_id=" + droppedFlowRule
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		var page httpx.EventPage[alert.Event]
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("Hubble alert response %d: %s", w.Code, w.Body)
		}
		return page.Items
	}
	alerts := readAlerts(first)
	if len(alerts) != 2 || alerts[0].Source != detection.Hubble || alerts[0].Status != alert.Open ||
		alerts[0].Flow == nil || alerts[0].Flow.ID != record.ID || alerts[1].Flow == nil || alerts[1].Flow.ID != firstID {
		t.Fatalf("unexpected Hubble alerts after repeated delivery: %+v", alerts)
	}
	if foreign := readAlerts(second); len(foreign) != 0 {
		t.Fatalf("Hubble alerts escaped the ingest cluster: %+v", foreign)
	}
}
