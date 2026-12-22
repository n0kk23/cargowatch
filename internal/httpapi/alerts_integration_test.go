//go:build integration

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
	"uuid"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	alertservice "cargowatch/internal/event/alert/service"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpx"
)

func verifyAlertFeed(t *testing.T, handler http.Handler, db *eventstore.ClickHouse, clusterID string) {
	t.Helper()
	const otherCluster = "38347ca7-95cb-4b80-84cb-a869fd5dbf22"
	when := time.Date(2026, time.December, 8, 9, 0, 0, 0, time.UTC)
	record := audit.Event{
		ClusterID:    clusterID,
		AuditID:      "alert-feed-exec",
		Stage:        auditv1.StageResponseComplete,
		RequestedAt:  when,
		ObservedAt:   when.Add(time.Second),
		Actor:        audit.Identity{Username: "alice"},
		Impersonated: &audit.Identity{Username: "operations"},
		Target:       &audit.Resource{Resource: "pods", Subresource: "exec", Namespace: "demo", Name: "app"},
		Outcome:      audit.OutcomeAccepted,
	}
	otherStage := record
	otherStage.Stage = auditv1.StageResponseStarted
	otherStage.Actor.Username = "earlier-stage-actor"
	other := record
	other.ClusterID = otherCluster
	other.Actor.Username = "foreign-actor"
	if err := db.InsertAudit(t.Context(), []audit.Event{record, otherStage, other}); err != nil {
		t.Fatal(err)
	}

	key, err := json.Marshal(record.CursorKey())
	if err != nil {
		t.Fatal(err)
	}
	accepted := detection.Alert{
		RuleID:      detection.AcceptedPodExecRule,
		Source:      detection.KubernetesAudit,
		ClusterID:   clusterID,
		Namespace:   record.Target.Namespace,
		EventTimeUS: when.UnixMicro(),
		EventKey:    key,
	}
	sequence := accepted
	sequence.RuleID = detection.PodExecProcessRule
	sequence.Namespace = ""
	sequence.Sequence = &exec.Sequence{State: exec.StateAmbiguous, Reason: exec.ReasonMultipleProcessesInWindow}
	stale := sequence
	stale.Sequence = &exec.Sequence{State: exec.StatePossible, Reason: exec.ReasonSingleProcessInWindow}
	stale.Version, err = db.ReserveStateVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	sequence.Version, err = db.ReserveStateVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	foreign := accepted
	foreign.ClusterID = otherCluster
	if err := db.InsertAlerts(t.Context(), []detection.Alert{accepted, sequence, foreign}); err != nil {
		t.Fatal(err)
	}
	// A worker may publish the older result after another worker updated the same sequence.
	if err := db.InsertAlerts(t.Context(), []detection.Alert{stale}); err != nil {
		t.Fatal(err)
	}

	params := url.Values{"cluster_id": {clusterID}, "limit": {"1"}, "from": {when.Format(time.RFC3339)}}
	read := func() httpx.EventPage[alert.Event] {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/alerts?"+params.Encode(), nil))
		if response.Code != http.StatusOK {
			t.Fatalf("alert feed: status = %d, body = %q", response.Code, response.Body)
		}
		var page httpx.EventPage[alert.Event]
		if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}
	first := read()
	if len(first.Items) != 1 || first.NextCursor == "" {
		t.Fatalf("unexpected alert page: %+v", first)
	}
	item := first.Items[0]
	if item.RuleID != detection.PodExecProcessRule || item.Title == "" || item.AuditID != record.AuditID ||
		item.Summary != "alice acting as operations requested execution in demo/app." ||
		item.Sequence == nil || item.Sequence.State != exec.StateAmbiguous || item.Audit == nil ||
		item.Audit.Actor.Username != "alice" || item.Audit.Impersonated == nil || item.Audit.Impersonated.Username != "operations" ||
		item.Audit.Target == nil || item.Audit.Target.Namespace != "demo" || item.Audit.Target.Name != "app" {
		t.Fatalf("unexpected alert context: %+v", item)
	}

	params.Set("cursor", first.NextCursor)
	second := read()
	if len(second.Items) != 1 || second.Items[0].RuleID != detection.AcceptedPodExecRule || second.NextCursor != "" {
		t.Fatalf("unexpected second alert page: %+v", second)
	}
	params.Del("cursor")
	params.Set("namespace", record.Target.Namespace)
	if scoped := read(); len(scoped.Items) != 1 || scoped.Items[0].RuleID != accepted.RuleID || scoped.NextCursor != "" {
		t.Fatalf("namespace feed included an alert without scope: %+v", scoped)
	}
	params.Set("namespace", "another")
	if scoped := read(); len(scoped.Items) != 0 || scoped.NextCursor != "" {
		t.Fatalf("namespace feed included a foreign alert: %+v", scoped)
	}
	params.Del("namespace")
	params.Set("rule_id", detection.AcceptedPodExecRule)
	if filtered := read(); len(filtered.Items) != 1 || filtered.Items[0].RuleID != detection.AcceptedPodExecRule {
		t.Fatalf("unexpected filtered alerts: %+v", filtered)
	}
	params.Set("from", when.Add(time.Second).Format(time.RFC3339))
	if filtered := read(); len(filtered.Items) != 0 {
		t.Fatalf("unexpected alerts outside time range: %+v", filtered)
	}

	acceptedItem := second.Items[0]
	acceptedKey, err := acceptedItem.ID.Key()
	if err != nil || acceptedKey.RuleID != detection.AcceptedPodExecRule || acceptedItem.Status != alert.Open {
		t.Fatalf("unexpected alert identity or status: %+v, error = %v", acceptedItem, err)
	}
	if exists, err := db.AlertExists(t.Context(), clusterID, record.Target.Namespace, acceptedKey); err != nil || !exists {
		t.Fatalf("alert key lookup: exists = %v, error = %v", exists, err)
	}

	if exists, err := db.AlertExists(t.Context(), clusterID, "another", acceptedKey); err != nil || exists {
		t.Fatalf("alert key lookup crossed namespaces: exists = %v, error = %v", exists, err)
	}

	const scanLimit = 1 // alerts inspected in each scan
	service := alertservice.New(db, statusFixture{acceptedItem.ID.Digest(): {Status: alert.Acknowledged}}, scanLimit, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultAlertStatusTimeout})
	query := alert.Query{
		ClusterID: uuid.MustParse(clusterID),
		FromUS:    when.UnixMicro(),
		ThroughUS: when.UnixMicro(),
		Status:    alert.Acknowledged,
		Limit:     scanLimit,
	}
	empty, err := service.List(t.Context(), query)
	if err != nil || len(empty.Items) != 0 || empty.Next == nil {
		t.Fatalf("expected a continuation after the unmatched alert: %+v, error = %v", empty, err)
	}
	query.After = empty.Next
	matched, err := service.List(t.Context(), query)
	if err != nil || len(matched.Items) != 1 || matched.Next != nil ||
		matched.Items[0].ID != acceptedItem.ID || matched.Items[0].Status != alert.Acknowledged {
		t.Fatalf("expected the acknowledged alert after continuation: %+v, error = %v", matched, err)
	}
}

type statusFixture map[string]alert.State

func (fixture statusFixture) ListAlertStatuses(_ context.Context, _ uuid.UUID, digests []string) (map[string]alert.State, error) {
	states := make(map[string]alert.State)
	for _, digest := range digests {
		if state, ok := fixture[digest]; ok {
			states[digest] = state
		}
	}
	return states, nil
}

func (statusFixture) SetAlertStatus(context.Context, uuid.UUID, string, alert.Status, *uuid.UUID) (alert.State, error) {
	return alert.State{}, alert.ErrStatusUnavailable
}
