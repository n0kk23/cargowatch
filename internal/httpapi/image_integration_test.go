//go:build integration

package httpapi

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
	"uuid"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
	imageservice "cargowatch/internal/event/image/service"
	"cargowatch/internal/eventstore"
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
	var digest [sha256.Size]byte
	randfill.NewWithSeed(1).Fill(&digest)
	imageID := "sha256:" + hex.EncodeToString(digest[:])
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
		params.Set("cluster_id", clusterID)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, testAPIPath+"/images/events?"+params.Encode(), nil))
		var page httpx.EventPage[image.Event]
		if w.Code != http.StatusOK {
			t.Fatalf("image events status = %d, body = %s", w.Code, w.Body)
		}
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}

	input := observation.Input{Pod: pod}
	records, err := input.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if err := images.Ingest(t.Context(), uuid.MustParse(clusterID), records); err != nil {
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
		handler.ServeHTTP(w, newImportRequest("/v1/ingest/"+clusterID+"/image-observations", bytes.NewReader(raw)))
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

	restarted := pod.DeepCopy()
	status := &restarted.Status.ContainerStatuses[0]
	status.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
		ContainerID: status.ContainerID,
		StartedAt:   status.State.Running.StartedAt,
	}
	status.ContainerID, status.State.Running.StartedAt = "containerd://restarted", metav1.NewTime(at.Add(time.Second))
	post(observation.Input{Pod: restarted})
	used := get(url.Values{"kind": {string(image.Used)}, "pod_uid": {string(pod.UID)}}).Items
	if len(used) != 2 || used[0].ContainerID != status.ContainerID ||
		used[1].ContainerID != "containerd://app" || used[1].Source != image.PodStatus || used[1].ImageID != imageID {
		t.Fatalf("unexpected image usage after restart: %+v", used)
	}

	last := at.Add(time.Minute + 50*time.Microsecond)
	newer := pull.DeepCopy()
	newer.Source.Host = ""
	newer.Series = &corev1.EventSeries{Count: 3, LastObservedTime: metav1.NewMicroTime(last)}
	post(observation.Input{Pod: pod, Events: []corev1.Event{*newer}})
	post(observation.Input{Events: []corev1.Event{*newer}})
	post(observation.Input{Events: []corev1.Event{pull}})
	pulled := get(url.Values{"kind": {string(image.Pulled)}, "pod_uid": {string(pod.UID)}}).Items
	if len(pulled) != 1 || pulled[0].Node != pod.Spec.NodeName ||
		pulled[0].ObservationCount != 3 || pulled[0].LastObservedAt == nil ||
		!pulled[0].LastObservedAt.Equal(last) {
		t.Fatalf("unexpected pull history after replay: %+v", pulled)
	}
	if filtered := get(url.Values{"kind": {string(image.Pulled)}, "node": {pod.Spec.NodeName}}).Items; len(filtered) != 1 {
		t.Fatalf("unexpected pull history filtered by node: %+v", filtered)
	}
}

const migrationOrganization = "image-migration"

func seedPreviousImageObservations(t *testing.T, db *sql.DB) {
	t.Helper()

	at := time.Date(2026, 11, 21, 15, 1, 0, 0, time.UTC)
	first := image.Event{
		ID:         "containerd://migrated",
		OccurredAt: at,
		ClusterID:  testClusterID,
		Node:       "node",
		PodUID:     "pod",
		ImageID:    "sha256:migrated",
		Kind:       image.Used,
		Source:     image.PodStatus,
	}
	previous := first
	previous.Source, previous.ImageID = image.PodLastTermination, ""
	last := at.Add(time.Minute)
	pull := image.Event{
		ID:               "migrated-kubelet-event",
		OccurredAt:       at,
		ClusterID:        testClusterID,
		Node:             "node",
		PodUID:           first.PodUID,
		Kind:             image.Pulled,
		Source:           image.Kubelet,
		ObservationCount: 2,
		LastObservedAt:   &last,
	}
	oldPull := pull
	oldPull.Node, oldPull.ObservationCount, oldPull.LastObservedAt = "", 1, nil

	for _, record := range []image.Event{first, previous, pull, oldPull} {
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.ExecContext(t.Context(), `INSERT INTO cargowatch_image_events
			(organization_id, occurred_us, cluster_id, node, source, event_id, pod_uid, image_id, event_kind, payload)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			migrationOrganization, record.OccurredAt.UnixMicro(), record.ClusterID, record.Node, string(record.Source),
			record.ID, record.PodUID, record.ImageID, string(record.Kind), string(raw))
		if err != nil {
			t.Fatal(err)
		}
	}
}

func checkMigratedImageObservations(t *testing.T, db *eventstore.ClickHouse) {
	t.Helper()

	query := image.Query{ClusterID: testClusterID, Limit: 10}
	records, err := db.ListImages(t.Context(), query)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].Source != image.PodStatus || records[0].ImageID != "sha256:migrated" ||
		records[1].Source != image.Kubelet || records[1].Node != "node" || records[1].ObservationCount != 2 ||
		records[1].LastObservedAt == nil {
		t.Fatalf("unexpected migrated image observations: %+v", records)
	}
}
