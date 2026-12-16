//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
	"uuid"

	"cargowatch/internal/event/deployment"
	deploymentservice "cargowatch/internal/event/deployment/service"
	"cargowatch/internal/httpx"
)

func checkDeploymentChanges(t *testing.T, svc *deploymentservice.Service) {
	t.Helper()

	const clusterID = "67f4ae76-e0f0-4bc7-86cd-cbd934820036"
	const foreignID = "67f4ae76-e0f0-4bc7-86cd-cbd934820037"
	at := time.Date(2026, 12, 7, 9, 0, 0, 123_456_789, time.UTC)
	firstChange := deployment.Transition{
		Namespace:          "test",
		Deployment:         "web",
		DeploymentUID:      "deployment-uid",
		CreatedAt:          at,
		ObservedAt:         at.Add(time.Minute),
		PreviousGeneration: 1,
		Generation:         2,
		Changes: []deployment.Change{
			{Container: "app", Field: deployment.Env, Variable: "MODE", Kind: deployment.Modified},
			{
				Container: "app",
				Field:     deployment.EnvFrom,
				Kind:      deployment.Modified,
				Before:    []deployment.Reference{{Kind: deployment.ConfigMap, Name: "app-v1"}},
				After:     []deployment.Reference{{Kind: deployment.ConfigMap, Name: "app-v2"}},
			},
		},
	}
	secondChange := deployment.Transition{
		Namespace:          "test",
		Deployment:         "web",
		DeploymentUID:      "deployment-uid",
		CreatedAt:          at.In(time.FixedZone("UTC+3", 3*int(time.Hour/time.Second))),
		ObservedAt:         at.Add(2 * time.Minute),
		PreviousGeneration: 2,
		Generation:         3,
		Changes: []deployment.Change{
			{Container: "app", Field: deployment.Env, Variable: "MODE", Kind: deployment.Removed},
		},
	}

	handler := New(Config{
		Deployments:     svc,
		HTTPImportToken: testImportToken,
		IsClusterEnabled: func(_ context.Context, id uuid.UUID) (bool, error) {
			return id.String() == clusterID || id.String() == foreignID, nil
		},
	})
	post := func(cluster string, payload []byte, status int) {
		t.Helper()

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, newImportRequest("/v1/ingest/"+cluster+"/deployment-changes", bytes.NewReader(payload)))
		if w.Code != status {
			t.Fatalf("POST deployment change = %d, want %d, body = %s", w.Code, status, w.Body)
		}
	}
	firstJSON, err := json.Marshal(firstChange)
	if err != nil {
		t.Fatal(err)
	}
	secondJSON, err := json.Marshal(secondChange)
	if err != nil {
		t.Fatal(err)
	}
	post(clusterID, firstJSON, http.StatusNoContent)
	post(clusterID, secondJSON, http.StatusNoContent)
	post(clusterID, firstJSON, http.StatusNoContent)
	post(foreignID, secondJSON, http.StatusNoContent)
	post("67f4ae76-e0f0-4bc7-86cd-cbd934820038", secondJSON, http.StatusNotFound)
	post(clusterID, []byte(`{"changes":[{"value":"raw"}]}`), http.StatusBadRequest)
	post(clusterID, append(bytes.Clone(firstJSON), firstJSON...), http.StatusBadRequest)

	params := url.Values{"cluster_id": {clusterID}, "namespace": {"test"}, "deployment": {"web"}, "limit": {"1"}}
	list := func() httpx.EventPage[deployment.Event] {
		t.Helper()

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/deployments/changes?"+params.Encode(), nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET deployment changes = %d, body = %s", w.Code, w.Body)
		}
		var page httpx.EventPage[deployment.Event]
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}
	first := list()
	if len(first.Items) != 1 || first.Items[0].Generation != 3 || first.NextCursor == "" {
		t.Fatalf("first page = %+v", first)
	}
	params.Set("cursor", first.NextCursor)
	next := list()
	if len(next.Items) != 1 || next.Items[0].Generation != 2 || next.Items[0].ClusterID != clusterID || next.NextCursor != "" {
		t.Fatalf("second page = %+v", next)
	}
	fields := next.Items[0].Changes
	if len(fields) != 2 || fields[0].Variable != "MODE" || fields[0].Kind != deployment.Modified ||
		len(fields[1].Before) != 1 || len(fields[1].After) != 1 ||
		fields[1].Before[0].Name != "app-v1" || fields[1].After[0].Name != "app-v2" {
		t.Fatalf("stored changes = %+v", fields)
	}
	params.Del("cursor")
	params.Set("namespace", "another")
	if page := list(); len(page.Items) != 0 {
		t.Fatalf("another namespace returned %+v", page)
	}
	params.Set("namespace", "test")
	params.Set("deployment", "another")
	if page := list(); len(page.Items) != 0 {
		t.Fatalf("another deployment returned %+v", page)
	}
}
