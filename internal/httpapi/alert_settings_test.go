package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/event/alert"
	alerthandler "cargowatch/internal/event/alert/handler"
)

func TestAlertSettingsScope(t *testing.T) {
	const namespace = "payments"
	clusterID := uuid.MustParse(testClusterID)
	sessions := &testSessions{active: true}
	settings := &alertSettingsFixture{}
	handler := New(Config{
		Accounts:      accounthandler.New(nil, sessions, false),
		AlertSettings: settings,
	})

	scope := "?cluster_id=" + testClusterID
	routes := "/v1/alert-routes" + scope
	rules := "/v1/detection-rules/accepted-pods-exec" + scope
	check := func(method, path, body string, want int) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Errorf("%s %s = %d, want %d, body %s", method, path, response.Code, want, response.Body)
		}
	}
	const routeRequest = `{"ruleId":"accepted-pods-exec","channel":"ops"}`
	const ruleRequest = `{"enabled":false}`

	sessions.grants = []account.Grant{{Role: account.ClusterReader, ClusterID: &clusterID}}
	check(http.MethodPost, routes, routeRequest, http.StatusForbidden)
	check(http.MethodPut, rules, ruleRequest, http.StatusForbidden)

	sessions.grants = []account.Grant{{Role: account.ClusterOperator, ClusterID: &clusterID, Namespace: namespace}}
	check(http.MethodPost, routes, routeRequest, http.StatusForbidden)
	check(http.MethodPost, routes+"&namespace=another", routeRequest, http.StatusForbidden)
	check(http.MethodPost, routes+"&namespace="+namespace, routeRequest, http.StatusCreated)
	check(http.MethodPut, rules, ruleRequest, http.StatusForbidden)
	check(http.MethodPut, rules+"&namespace="+namespace, ruleRequest, http.StatusBadRequest)
	if settings.routeScope != (account.Scope{ClusterID: clusterID, Namespace: namespace}) || len(settings.ruleClusters) != 0 {
		t.Fatalf("namespace operator reached unexpected scopes: %+v %v", settings.routeScope, settings.ruleClusters)
	}

	sessions.grants = []account.Grant{{Role: account.ClusterOperator, ClusterID: &clusterID}}
	check(http.MethodPut, rules, ruleRequest, http.StatusNoContent)
	if len(settings.ruleClusters) != 1 || settings.ruleClusters[0] != clusterID {
		t.Fatalf("cluster operator reached unexpected scopes: %v", settings.ruleClusters)
	}
}

func TestDetectionModeRequiresInstallationAdmin(t *testing.T) {
	const path = "/v1/detection-mode"
	const enableDetection = `{"enabled":true}`
	clusterID := uuid.MustParse(testClusterID)
	sessions := &testSessions{active: true}
	mode := &detectionModeFixture{}
	handler := New(Config{
		Accounts:      accounthandler.New(nil, sessions, false),
		DetectionMode: mode,
	})
	request := func(method, body string, authenticated bool, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if authenticated {
			req.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("%s %s = %d, want %d, body %s", method, path, response.Code, want, response.Body)
		}
		return response
	}

	request(http.MethodPut, enableDetection, false, http.StatusUnauthorized)
	sessions.grants = []account.Grant{{Role: account.ClusterOperator, ClusterID: &clusterID}}
	request(http.MethodPut, enableDetection, true, http.StatusForbidden)
	request(http.MethodGet, "", true, http.StatusForbidden)
	if mode.enabled {
		t.Fatal("unauthorized caller enabled detection")
	}

	sessions.grants = []account.Grant{{Role: account.InstallationAdmin}}
	request(http.MethodPut, `{}`, true, http.StatusBadRequest)
	request(http.MethodPut, enableDetection, true, http.StatusNoContent)
	response := request(http.MethodGet, "", true, http.StatusOK)
	if !mode.enabled || strings.TrimSpace(response.Body.String()) != enableDetection {
		t.Fatalf("expected detection to be enabled, response body %s", response.Body)
	}
}

type detectionModeFixture struct {
	enabled bool
}

func (m *detectionModeFixture) DetectionEnabled(context.Context) (bool, error) {
	return m.enabled, nil
}

func (m *detectionModeFixture) SetDetectionMode(_ context.Context, enabled bool) error {
	m.enabled = enabled
	return nil
}

type alertSettingsFixture struct {
	alerthandler.Settings
	routeScope   account.Scope
	ruleClusters []uuid.UUID
}

func (f *alertSettingsFixture) CreateRoute(_ context.Context, scope account.Scope, ruleID, channel string) (alert.Route, error) {
	f.routeScope = scope
	return alert.Route{RuleID: ruleID, Channel: channel}, nil
}

func (f *alertSettingsFixture) SetRule(_ context.Context, clusterID uuid.UUID, _ string, _ bool) error {
	f.ruleClusters = append(f.ruleClusters, clusterID)
	return nil
}
