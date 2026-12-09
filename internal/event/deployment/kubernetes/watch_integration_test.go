//go:build integration

package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes/fake"

	"cargowatch/internal/event/deployment"
	"cargowatch/internal/event/deployment/webhook"
	"cargowatch/internal/secret"
)

func TestWatchDeploymentPublishesAndRetriesRedactedTransition(t *testing.T) {
	const (
		clusterID = "00000000-0000-4000-8000-000000000001"
		oldValue  = "private-value-before"
		newValue  = "private-value-after"
	)
	observedAt := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	before := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name:              "web",
		Namespace:         "selected",
		UID:               "web-uid",
		ResourceVersion:   "1",
		Generation:        1,
		CreationTimestamp: metav1.NewTime(observedAt.Add(-time.Hour)),
	}}
	before.Spec.Template.Spec.Containers = []corev1.Container{{
		Name: "web",
		Env:  []corev1.EnvVar{{Name: "TOKEN", Value: oldValue}},
	}}
	client := fake.NewClientset(before)

	requests := make(chan []byte, 3)
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/ingest/"+clusterID+"/deployment-changes" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		select {
		case requests <- body:
		default:
			t.Error("unexpected additional delivery")
		}
	}))
	defer server.Close()
	publisher, err := webhook.New(secret.New(server.URL), clusterID)
	if err != nil {
		t.Fatal(err)
	}

	core, logs := observer.New(zap.InfoLevel)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, client, []string{"selected", " other ", "selected"}, publisher.Publish,
			func() time.Time { return observedAt }, zap.New(core))
	}()
	if err := wait.PollUntilContextCancel(ctx, 10*time.Millisecond, true, func(context.Context) (bool, error) {
		return logs.FilterMessage("Deployment watches synchronized").Len() == 1, nil
	}); err != nil {
		t.Fatalf("Deployment informers did not synchronize: %v", err)
	}

	deployments := client.AppsV1().Deployments("selected")
	scaled := before.DeepCopy()
	scaled.Generation, scaled.ResourceVersion = 2, "2"
	scaled.Spec.Replicas = new(int32(3))
	if _, err := deployments.Update(ctx, scaled, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	after := scaled.DeepCopy()
	after.Generation, after.ResourceVersion = 3, "3"
	after.Spec.Template.Spec.Containers[0].Env[0].Value = newValue
	if _, err := deployments.Update(ctx, after, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	var bodies [][]byte
	for range 2 {
		select {
		case body := <-requests:
			bodies = append(bodies, body)
		case <-ctx.Done():
			t.Fatalf("received %d of 2 deliveries: %v", len(bodies), ctx.Err())
		}
	}
	if !bytes.Equal(bodies[0], bodies[1]) {
		t.Fatal("retry changed the serialized transition")
	}
	if bytes.Contains(bodies[0], []byte(oldValue)) || bytes.Contains(bodies[0], []byte(newValue)) {
		t.Fatal("request exposed a literal environment value")
	}
	var transition deployment.Transition
	if err := json.Unmarshal(bodies[0], &transition); err != nil {
		t.Fatal(err)
	}
	if transition.DeploymentUID != string(before.UID) || transition.Namespace != before.Namespace ||
		transition.PreviousGeneration != 2 || transition.Generation != 3 || !transition.ObservedAt.Equal(observedAt) ||
		len(transition.Changes) != 1 || transition.Changes[0].Variable != "TOKEN" || transition.Changes[0].Kind != deployment.Modified {
		t.Fatalf("unexpected redacted transition: %+v", transition)
	}
	for _, action := range client.Actions() {
		if namespace := action.GetNamespace(); namespace != "selected" && namespace != "other" {
			t.Errorf("watcher accessed unexpected namespace %q", namespace)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("watcher did not exit on cancellation")
	}
}
