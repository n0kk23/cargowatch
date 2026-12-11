//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"uuid"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"cargowatch/internal/event/deployment"
	deploymentkube "cargowatch/internal/event/deployment/kubernetes"
	deploymentservice "cargowatch/internal/event/deployment/service"
	"cargowatch/internal/httpx"
)

func checkDeploymentChanges(t *testing.T, svc *deploymentservice.Service) {
	t.Helper()

	const clusterID = "67f4ae76-e0f0-4bc7-86cd-cbd934820036"
	const foreignID = "67f4ae76-e0f0-4bc7-86cd-cbd934820037"
	const oldValue, newValue = "old-literal-value", "new-literal-value"
	at := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	before := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "web",
			Namespace:         "test",
			UID:               "deployment-uid",
			Generation:        1,
			CreationTimestamp: metav1.NewTime(at),
		},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "app",
				Env:  []corev1.EnvVar{{Name: "MODE", Value: oldValue}},
				EnvFrom: []corev1.EnvFromSource{{
					ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-v1"}},
				}},
			}},
		}}},
	}
	second := before.DeepCopy()
	second.Generation = 2
	second.Spec.Template.Spec.Containers[0].Env[0].Value = newValue
	second.Spec.Template.Spec.Containers[0].EnvFrom[0].ConfigMapRef.Name = "app-v2"
	third := second.DeepCopy()
	third.Generation = 3
	third.Spec.Template.Spec.Containers[0].Env = nil

	firstChange, ok := deploymentkube.Compare(before, second, at.Add(time.Minute))
	if !ok || len(firstChange.Changes) != 2 {
		t.Fatalf("first transition = %+v, want literal and envFrom changes", firstChange)
	}
	secondChange, ok := deploymentkube.Compare(second, third, at.Add(2*time.Minute))
	if !ok {
		t.Fatal("removed variable was not detected")
	}

	handler := New(Config{
		Deployments: svc,
		IsClusterEnabled: func(_ context.Context, id uuid.UUID) (bool, error) {
			return id.String() == clusterID || id.String() == foreignID, nil
		},
	})
	post := func(cluster string, payload []byte, status int) {
		t.Helper()

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/ingest/"+cluster+"/deployment-changes", bytes.NewReader(payload)))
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
	if bytes.Contains(firstJSON, []byte(oldValue)) || bytes.Contains(firstJSON, []byte(newValue)) {
		t.Fatal("literal ENV values reached the wire")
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
		if strings.Contains(w.Body.String(), oldValue) || strings.Contains(w.Body.String(), newValue) {
			t.Fatal("literal ENV values reached the response")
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
