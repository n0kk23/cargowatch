//go:build integration

package httpapi

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	alertservice "cargowatch/internal/event/alert/service"
	"cargowatch/internal/event/operator"
	operatorservice "cargowatch/internal/event/operator/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/httpx"
)

func verifyOperatorActions(t *testing.T, db *eventstore.ClickHouse, conn *sql.DB) {
	t.Helper()
	const (
		clusterID = "00000000-0000-0000-0000-000000000736"
		issuer    = "https://issuer.example/operators"
		namespace = "payments"
		channel   = "ops"
		history   = "/v1/operator-actions"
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
	cluster := uuid.MustParse(clusterID)
	scope := account.Scope{ClusterID: cluster, Namespace: namespace}
	ctx := account.WithCurrentUser(t.Context(), account.Profile{ID: testProfileID})
	store := eventstore.NewAccountStore(db, issuer, "")
	binding := account.RoleBinding{Group: "/payments", Grant: account.Grant{Role: account.ClusterReader, ClusterID: &cluster, Namespace: namespace}}
	if err := store.GrantRole(ctx, issuer, binding); err != nil {
		t.Fatal(err)
	}
	if err := store.RevokeRole(ctx, issuer, binding); err != nil {
		t.Fatal(err)
	}
	if err := store.ReplaceRolePermissions(ctx, account.RolePermissions{Role: account.ClusterReader, Permissions: []account.Permission{}}); err != nil {
		t.Fatal(err)
	}
	for _, enabled := range []bool{false, true} {
		if err := db.WriteDetectionSetting(ctx, cluster, detection.AcceptedPodExecRule, enabled); err != nil {
			t.Fatal(err)
		}
	}
	route, err := db.CreateAlertRoute(ctx, scope, detection.AcceptedPodExecRule, channel)
	if err != nil {
		t.Fatal(err)
	}

	sessions := &testSessions{active: true, grants: []account.Grant{{Role: account.InstallationAdmin}}}
	timeouts := event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}
	handler := New(Config{
		Accounts:        accounthandler.New(nil, sessions, false),
		AlertSettings:   alertservice.NewSettings(db, nil, nil, timeouts),
		OperatorActions: operatorservice.New(db, timeouts.Read),
	})
	request := func(method, path string, want int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		req.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("%s %s: %d, want %d: %s", method, path, response.Code, want, response.Body)
		}
		return response.Body.Bytes()
	}
	const query = "?cluster_id=" + clusterID + "&namespace=" + namespace
	for range 2 {
		request(http.MethodDelete, "/v1/alert-routes/"+route.ID.String()+query, http.StatusNoContent)
	}
	if routes, err := db.ListAlertRoutes(ctx, scope); err != nil || len(routes) != 0 {
		t.Fatalf("deleted routes: %+v, %v", routes, err)
	}
	if grants, err := store.ListRoleBindings(ctx, issuer); err != nil || len(grants) != 0 {
		t.Fatalf("revoked grants: %+v, %v", grants, err)
	}
	if rules, err := db.ListDetectionSettings(ctx, cluster); err != nil || !rules[detection.AcceptedPodExecRule] {
		t.Fatalf("current rules: %+v, %v", rules, err)
	}

	found := make(map[operator.Action]bool)
	params := url.Values{
		"actor_id": {testProfileID.String()},
		"limit":    {"2"},
	}
	for {
		var page httpx.EventPage[operator.Event]
		if err := json.Unmarshal(request(http.MethodGet, history+"?"+params.Encode(), http.StatusOK), &page); err != nil {
			t.Fatal(err)
		}
		for _, item := range page.Items {
			if found[item.Action] || item.ActorID != testProfileID.String() || item.ChangedAt.IsZero() {
				t.Fatalf("unexpected action: %+v", item)
			}
			found[item.Action] = true
			switch item.Action {
			case operator.DeleteRoute, operator.CreateRoute:
				if item.Channel != channel || item.RuleID != route.RuleID || item.RouteID != route.ID.String() || item.Namespace != namespace {
					t.Fatalf("route evidence: %+v", item)
				}
			case operator.ReplacePermissions:
				if item.Permissions == nil || len(item.Permissions) != 0 {
					t.Fatalf("empty policy lost: %+v", item)
				}
			case operator.GrantRole, operator.RevokeRole:
				if item.Group != binding.Group || item.Role != binding.Role {
					t.Fatalf("binding: %+v", item)
				}
			}
		}
		if page.NextCursor == "" {
			break
		}
		if len(page.Items) == 0 {
			t.Fatal("empty page with continuation")
		}
		params.Set("cursor", page.NextCursor)
	}
	for _, action := range []operator.Action{operator.GrantRole, operator.RevokeRole, operator.ReplacePermissions, operator.EnableRule, operator.DisableRule, operator.CreateRoute, operator.DeleteRoute} {
		if !found[action] {
			t.Errorf("missing %s", action)
		}
	}
	request(http.MethodGet, history+"?namespace="+namespace, http.StatusBadRequest)
	request(http.MethodGet, history+"?action=invalid", http.StatusBadRequest)
	sessions.grants = []account.Grant{{Role: account.ClusterOperator, ClusterID: &cluster}}
	request(http.MethodGet, history+query, http.StatusForbidden)
	sessions.active = false
	request(http.MethodGet, history, http.StatusUnauthorized)
}
