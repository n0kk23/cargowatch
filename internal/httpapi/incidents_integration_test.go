//go:build integration

package httpapi

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	alertservice "cargowatch/internal/event/alert/service"
	"cargowatch/internal/event/incident"
	incidenthandler "cargowatch/internal/event/incident/handler"
	incidentservice "cargowatch/internal/event/incident/service"
	"cargowatch/internal/event/process"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/httpx"
)

func verifyIncidents(t *testing.T, db *eventstore.ClickHouse, conn *sql.DB) {
	t.Helper()
	const (
		clusterID = "00000000-0000-0000-0000-000000000735"
		namespace = "payments"
		maxAlerts = 3 // linked alerts per incident
	)
	at := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	if err := queries.New(conn).CreateCluster(t.Context(), queries.CreateClusterParams{
		ID:        clusterID,
		IsEnabled: true,
		Version:   1,
		CreatedAt: at,
		UpdatedAt: at,
	}); err != nil {
		t.Fatal(err)
	}

	record := process.Event{
		ClusterID:  clusterID,
		Namespace:  namespace,
		Node:       "node",
		Pod:        "api",
		Type:       process.Exec,
		OccurredAt: at,
		ExecID:     "exec-1",
		Binary:     "/bin/sh",
	}
	if err := db.InsertRuntime(t.Context(), []process.Event{record}); err != nil {
		t.Fatal(err)
	}
	key, err := json.Marshal(record.CursorKey())
	if err != nil {
		t.Fatal(err)
	}
	detected := detection.Alert{
		ClusterID:   clusterID,
		Namespace:   namespace,
		Source:      detection.Tetragon,
		RuleID:      "shell",
		EventTimeUS: at.UnixMicro(),
		EventKey:    key,
	}
	if err := db.InsertAlerts(t.Context(), []detection.Alert{detected}); err != nil {
		t.Fatal(err)
	}
	alertKey := alert.Key{
		OccurredUS: detected.EventTimeUS,
		RuleID:     detected.RuleID,
		Source:     detected.Source,
		EventKey:   string(key),
	}
	cluster := uuid.MustParse(clusterID)
	sessions := &testSessions{active: true, grants: []account.Grant{{Role: account.ClusterOperator, ClusterID: &cluster, Namespace: namespace}}}
	timeouts := event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}
	alerts := alertservice.New(db, db, 0, timeouts)
	handler := New(Config{
		Accounts:  accounthandler.New(nil, sessions, false),
		Incidents: incidentservice.New(db, alerts, timeouts, maxAlerts),
	})
	request := func(method, path string, body []byte, want int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, "/v1/incidents"+path, bytes.NewReader(body))
		req.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("%s %s: %d, want %d: %s", method, path, response.Code, want, response.Body)
		}
		return response.Body.Bytes()
	}
	const base = "?cluster_id=" + clusterID
	const scope = base + "&namespace=" + namespace
	badAssignee, err := json.Marshal(incident.Edit{Title: "Shell", Assignee: new("operator")})
	if err != nil {
		t.Fatal(err)
	}
	request(http.MethodPost, scope, badAssignee, http.StatusBadRequest)
	request(http.MethodGet, scope+"&assignee=operator", nil, http.StatusBadRequest)

	assignee := testProfileID.String()
	create, err := json.Marshal(incident.Edit{Title: "Shell", Assignee: &assignee})
	if err != nil {
		t.Fatal(err)
	}
	request(http.MethodPost, base, create, http.StatusForbidden)
	var created incident.Summary
	if err := json.Unmarshal(request(http.MethodPost, scope, create, http.StatusCreated), &created); err != nil {
		t.Fatal(err)
	}
	path := "/" + created.ID.String() + scope
	var manual incident.Investigation
	if err := json.Unmarshal(request(http.MethodGet, path, nil, http.StatusOK), &manual); err != nil {
		t.Fatal(err)
	}
	if manual.AlertCount != 0 || manual.Alerts == nil || len(manual.Alerts) != 0 ||
		manual.Status != incident.Open || manual.Assignee != assignee {
		t.Fatalf("unexpected manual incident: %+v", manual)
	}

	badPatch, err := json.Marshal(incidenthandler.UpdateRequest{
		Revision: created.Revision,
		Edit:     incident.Edit{Assignee: new("operator")},
	})
	if err != nil {
		t.Fatal(err)
	}
	request(http.MethodPatch, path, badPatch, http.StatusBadRequest)

	link, err := json.Marshal(incidenthandler.UpdateRequest{
		Revision: created.Revision,
		Edit:     incident.Edit{Add: []alert.ID{alertKey.ID()}, Assignee: new("")},
	})
	if err != nil {
		t.Fatal(err)
	}
	var linked incident.Summary
	if err := json.Unmarshal(request(http.MethodPatch, path, link, http.StatusOK), &linked); err != nil {
		t.Fatal(err)
	}
	if linked.Assignee != "" {
		t.Fatalf("assignee was not cleared: %q", linked.Assignee)
	}
	edit, err := json.Marshal(incidenthandler.UpdateRequest{
		Revision: linked.Revision,
		Edit:     incident.Edit{Status: incident.Resolved, Resolution: "maintenance"},
	})
	if err != nil {
		t.Fatal(err)
	}
	request(http.MethodPatch, path, edit, http.StatusOK)
	request(http.MethodPatch, path, edit, http.StatusConflict)

	sessions.grants[0].Role = account.ClusterReader
	request(http.MethodPatch, path, edit, http.StatusForbidden)
	var result incident.Investigation
	if err := json.Unmarshal(request(http.MethodGet, path, nil, http.StatusOK), &result); err != nil {
		t.Fatal(err)
	}
	const expectedChanges = 3 // create, link and resolve
	if len(result.History) != expectedChanges || result.History[0].Actor == nil || *result.History[0].Actor != testProfileID ||
		result.Resolution != "maintenance" || len(result.Alerts) != 1 || result.Alerts[0].Process == nil || result.Alerts[0].Process.Binary != record.Binary {
		t.Fatalf("unexpected investigation: %+v", result)
	}
	var page httpx.EventPage[incident.Summary]
	if err := json.Unmarshal(request(http.MethodGet, scope+"&q=shell&status="+string(incident.Resolved), nil, http.StatusOK), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != created.ID {
		t.Fatalf("list: %+v, %v", page, err)
	}
	sessions.grants[0].Namespace = "other"
	request(http.MethodGet, path, nil, http.StatusForbidden)
	request(http.MethodGet, "/"+created.ID.String()+base+"&namespace=other", nil, http.StatusNotFound)
}
