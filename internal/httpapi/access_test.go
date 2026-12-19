package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/cluster"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/audit"
	auditservice "cargowatch/internal/event/audit/service"
)

func TestOIDCClusterAccess(t *testing.T) {
	const (
		otherCluster = "67f4ae76-e0f0-4bc7-86cd-cbd934820012"
		events       = "/v1/events"
		clusters     = "/v1/clusters"
	)
	firstID, secondID := uuid.MustParse(testClusterID), uuid.MustParse(otherCluster)
	clusterPath := clusters + "/" + testClusterID
	registry := &accessTestRegistry{ids: []uuid.UUID{firstID, secondID}}
	var auditQueries []string
	var namespaces []string
	sessions := &testSessions{}
	handler := New(Config{
		Accounts: accounthandler.New(nil, sessions, false),
		Clusters: registry,
		Alerts:   accessTestAlertReader{},
		Audit: auditservice.New(testReader{list: func(query audit.Query) ([]audit.Event, error) {
			auditQueries = append(auditQueries, query.ClusterID)
			namespaces = append(namespaces, query.Namespace)
			return nil, nil
		}}, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
	})
	request := func(method, path string, crossSite bool) *httptest.ResponseRecorder {
		t.Helper()
		body := `{"isEnabled":false,"version":1}`
		if method == http.MethodPost {
			body = `{"name":"development"}`
		}
		if method == http.MethodDelete {
			body = ""
		}
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
		if crossSite {
			r.Header.Set("Sec-Fetch-Site", "cross-site")
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, r)
		return response
	}
	if got := request(http.MethodGet, events+"?cluster_id="+testClusterID, false).Code; got != http.StatusUnauthorized {
		t.Fatalf("anonymous read status = %d", got)
	}
	if got := request(http.MethodDelete, clusterPath, false).Code; got != http.StatusUnauthorized {
		t.Fatalf("anonymous delete status = %d", got)
	}
	sessions.active = true
	sessions.grants = []account.Grant{{Role: account.ClusterReader, ClusterID: &firstID}}

	response := request(http.MethodGet, clusters, false)
	var visible []struct{ ID uuid.UUID }
	if err := json.Unmarshal(response.Body.Bytes(), &visible); err != nil || response.Code != http.StatusOK ||
		len(visible) != 1 || visible[0].ID != firstID {
		t.Fatalf("reader cluster list: status=%d body=%s err=%v", response.Code, response.Body, err)
	}
	for _, path := range []string{
		events,
		"/v1/alerts",
		events + "/audit/runtime",
		"/v1/network/flows",
		"/v1/runtime/events",
		"/v1/images/events",
		"/v1/deployments/changes",
	} {
		if got := request(http.MethodGet, path+"?cluster_id="+otherCluster, false).Code; got != http.StatusForbidden {
			t.Errorf("reader accessed other cluster at %s, status=%d", path, got)
		}
	}
	for _, path := range []string{events, events + "?cluster_id=" + testClusterID + "&cluster_id=" + otherCluster} {
		if got := request(http.MethodGet, path, false).Code; got != http.StatusBadRequest {
			t.Errorf("invalid scope at %s, status=%d", path, got)
		}
	}
	if got := request(http.MethodGet, events+"?cluster_id="+testClusterID, false).Code; got != http.StatusOK ||
		!slices.Equal(auditQueries, []string{testClusterID}) {
		t.Fatalf("reader own-cluster read: status=%d downstream=%v", got, auditQueries)
	}
	if got := request(http.MethodPatch, clusters+"/"+testClusterID, false).Code; got != http.StatusForbidden {
		t.Fatalf("reader changed own cluster, status=%d", got)
	}
	if got := request(http.MethodDelete, clusterPath, false).Code; got != http.StatusForbidden {
		t.Fatalf("reader delete status=%d", got)
	}

	const namespace = "payments"
	sessions.grants = []account.Grant{{Role: account.ClusterReader, ClusterID: &firstID, Namespace: namespace}}
	scopedPath := events + "?cluster_id=" + testClusterID
	if got := request(http.MethodGet, scopedPath+"&namespace="+namespace, false).Code; got != http.StatusOK ||
		!slices.Equal(namespaces, []string{"", namespace}) {
		t.Fatalf("namespace read: status=%d downstream=%v", got, namespaces)
	}
	for _, path := range []string{
		scopedPath,
		scopedPath + "&namespace=another",
		events + "?cluster_id=" + otherCluster + "&namespace=" + namespace,
		events + "/audit/runtime?cluster_id=" + testClusterID,
	} {
		if got := request(http.MethodGet, path, false).Code; got != http.StatusForbidden {
			t.Errorf("namespace reader accessed %s, status=%d", path, got)
		}
	}
	if got := request(http.MethodGet, scopedPath+"&namespace="+namespace+"&namespace=another", false).Code; got != http.StatusBadRequest {
		t.Fatalf("duplicate namespace filter status=%d", got)
	}
	if got := request(http.MethodPatch, clusterPath, false).Code; got != http.StatusForbidden {
		t.Fatalf("namespace reader updated the cluster, status=%d", got)
	}
	response = request(http.MethodGet, clusters, false)
	if err := json.Unmarshal(response.Body.Bytes(), &visible); err != nil || response.Code != http.StatusOK || len(visible) != 0 {
		t.Fatalf("namespace reader cluster list: status=%d body=%s err=%v", response.Code, response.Body, err)
	}

	sessions.grants = []account.Grant{{Role: account.ClusterOperator, ClusterID: &firstID}}
	if got := request(http.MethodPost, clusters, false).Code; got != http.StatusForbidden {
		t.Fatalf("operator created a cluster, status=%d", got)
	}
	if got := request(http.MethodDelete, clusterPath, false).Code; got != http.StatusForbidden {
		t.Fatalf("operator delete status=%d", got)
	}
	if got := request(http.MethodPatch, clusters+"/"+otherCluster, false).Code; got != http.StatusForbidden {
		t.Fatalf("operator updated other cluster, status=%d", got)
	}
	if got := request(http.MethodPatch, clusters+"/"+testClusterID, true).Code; got != http.StatusForbidden {
		t.Fatalf("cross-site update status=%d", got)
	}
	if got := request(http.MethodPatch, clusters+"/"+testClusterID, false).Code; got != http.StatusNoContent ||
		!slices.Equal(registry.updated, []uuid.UUID{firstID}) {
		t.Fatalf("operator own-cluster update: status=%d updates=%v", got, registry.updated)
	}

	sessions.grants = []account.Grant{{Role: account.InstallationAdmin}}
	if got := request(http.MethodPost, clusters, false).Code; got != http.StatusCreated || !registry.created {
		t.Fatalf("administrator create status=%d, called=%v", got, registry.created)
	}
	if got := request(http.MethodDelete, clusterPath, true).Code; got != http.StatusForbidden || len(registry.deleted) != 0 {
		t.Fatalf("cross-site delete: status=%d deletions=%v", got, registry.deleted)
	}
	if got := request(http.MethodDelete, clusterPath, false).Code; got != http.StatusNoContent ||
		!slices.Equal(registry.deleted, []uuid.UUID{firstID}) {
		t.Fatalf("administrator delete: status=%d deletions=%v", got, registry.deleted)
	}
}

type accessTestAlertReader struct{}

func (accessTestAlertReader) List(context.Context, alert.Query) (event.Page[alert.Event, alert.Key], error) {
	return event.Page[alert.Event, alert.Key]{}, nil
}

type accessTestRegistry struct {
	ids     []uuid.UUID
	updated []uuid.UUID
	deleted []uuid.UUID
	created bool
}

func (r *accessTestRegistry) ListClusters(context.Context) ([]cluster.Cluster, error) {
	items := make([]cluster.Cluster, 0, len(r.ids))
	for _, id := range r.ids {
		items = append(items, cluster.Cluster{ID: id})
	}
	return items, nil
}

func (r *accessTestRegistry) CreateCluster(_ context.Context, name string) (cluster.Cluster, error) {
	r.created = true
	return cluster.Cluster{ID: r.ids[0], Name: name}, nil
}

func (r *accessTestRegistry) SetClusterEnabled(_ context.Context, id uuid.UUID, _ bool, _ int64) error {
	r.updated = append(r.updated, id)
	return nil
}

func (r *accessTestRegistry) DeleteCluster(_ context.Context, id uuid.UUID) error {
	r.deleted = append(r.deleted, id)
	return nil
}
