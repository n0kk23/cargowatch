//go:build integration

package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"cargowatch/internal/event"
	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
	imageservice "cargowatch/internal/event/image/service"
	"cargowatch/internal/httpx"
)

func checkImageAudit(
	t *testing.T,
	handler http.Handler,
	images *imageservice.Service,
	clusterID string,
) {
	t.Helper()

	at := time.Date(2026, 11, 21, 15, 1, 0, 0, time.UTC)
	const imageRef = "example.test/cargo/demo:1"
	const imageID = "sha256:demo"
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "app", Image: imageRef, ImagePullPolicy: corev1.PullNever}},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "app",
				ContainerID: "containerd://app",
				Image:       imageRef,
				ImageID:     imageID,
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at)}},
			}},
		},
	}
	pod.Name, pod.Namespace, pod.UID = "demo", "default", "image-pod"

	cache := corev1.Event{
		InvolvedObject: corev1.ObjectReference{
			Kind:      "Pod",
			Name:      pod.Name,
			UID:       pod.UID,
			Namespace: pod.Namespace,
			FieldPath: "spec.containers{app}",
		},
		Reason:  "Pulled",
		Message: "Container image \"" + imageRef + "\" already present on machine",
		Source:  corev1.EventSource{Component: "kubelet", Host: pod.Spec.NodeName},
	}
	cache.UID, cache.CreationTimestamp = "cache-1", metav1.NewTime(at)

	pull := cache
	pull.UID, pull.Message = "pull-1", "Successfully pulled image \""+imageRef+"\" in 1s"
	failed := cache
	failed.UID, failed.Reason, failed.Message = "failed-1", "Failed", "Failed to pull image \""+imageRef+"\": unavailable"
	foreign := cache
	foreign.UID, foreign.InvolvedObject.UID = "foreign-1", "other-pod"

	get := func(params url.Values) httpx.EventPage[image.Event] {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, testOrganizationPath+"/images/events?"+params.Encode(), nil))
		var page httpx.EventPage[image.Event]
		if w.Code != http.StatusOK {
			t.Fatalf("image events status = %d, body = %s", w.Code, w.Body)
		}
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}

	scope := event.Cluster{OrganizationID: testOrganizationID, ClusterID: clusterID}
	if err := images.IngestObservation(t.Context(), scope, observation.Input{Pod: pod}); err != nil {
		t.Fatal(err)
	}
	collected := get(url.Values{"pod_uid": {string(pod.UID)}})
	if len(collected.Items) != 1 || collected.Items[0].Kind != image.Used {
		t.Fatalf("image events after direct ingestion = %+v, want one usage event", collected.Items)
	}

	post := func(input observation.Input) {
		t.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/ingest/"+testClusterID+"/image-observations", bytes.NewReader(raw)))
		if w.Code != http.StatusNoContent {
			t.Fatalf("image observation status = %d, body = %s", w.Code, w.Body)
		}
	}
	for range 2 {
		post(observation.Input{Pod: pod, Events: []corev1.Event{cache, pull, failed, foreign}})
		post(observation.Input{Import: &observation.ImportRecord{
			RecordID:   "import-1",
			Node:       pod.Spec.NodeName,
			OccurredAt: at.Add(-time.Second),
			Image:      imageRef,
			ImageID:    imageID,
		}})
	}

	params := url.Values{"node": {pod.Spec.NodeName}, "limit": {"2"}}
	var all []image.Event
	for range 3 {
		page := get(params)
		all = append(all, page.Items...)
		if page.NextCursor == "" {
			break
		}
		params.Set("cursor", page.NextCursor)
	}
	if len(all) != 5 {
		t.Fatalf("image events = %+v, want 5 distinct events", all)
	}

	want := map[image.Kind]image.Origin{
		image.Used: image.Unknown, image.Cached: image.Unknown, image.PullFailed: image.Unknown,
		image.Pulled: image.Registry, image.Imported: image.ManualImport,
	}
	for _, event := range all {
		origin, ok := want[event.Kind]
		if !ok || event.Origin != origin {
			t.Fatalf("unexpected image event: %+v", event)
		}
		delete(want, event.Kind)
	}
	page := get(url.Values{"image_id": {imageID}, "kind": {string(image.Used)}, "pod_uid": {string(pod.UID)}})
	if len(page.Items) != 1 || page.Items[0].RequestedImage != imageRef || page.Items[0].PullPolicy != corev1.PullNever ||
		page.Items[0].Container != "app" {
		t.Fatalf("unexpected image usage: %+v", page)
	}
}
