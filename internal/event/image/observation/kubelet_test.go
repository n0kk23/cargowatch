package observation

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"cargowatch/internal/event/image"
)

func TestPullEvidence(t *testing.T) {
	event := corev1.Event{
		InvolvedObject: corev1.ObjectReference{
			Kind:      "Pod",
			Namespace: "default",
			Name:      "pod",
			UID:       "pod-id",
			FieldPath: "spec.containers{app}",
		},
		Reason:  "Failed",
		Message: `Failed to pull image "busybox": runtime error details`,
		Source:  corev1.EventSource{Component: "kubelet", Host: "node"},
	}
	event.UID, event.CreationTimestamp = "event-id", metav1.Unix(1, 0)

	evidence, ok := PullEvidence(&event)
	if !ok || evidence.Message != `Failed to pull image "busybox"` {
		t.Fatalf("unexpected evidence: %q, ok=%t", evidence.Message, ok)
	}
	kind, name := pullKind(evidence)
	if kind != image.PullFailed || name != "busybox" || evidence.InvolvedObject.UID != event.InvolvedObject.UID {
		t.Fatalf("unexpected image evidence for pod UID %q: %s %q", evidence.InvolvedObject.UID, kind, name)
	}

	event.Source.Component = "another-controller"
	if _, ok := PullEvidence(&event); ok {
		t.Fatal("accepted event from another controller")
	}
}

func TestPullHistoryDoesNotRequireCurrentPod(t *testing.T) {
	at := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	event := corev1.Event{
		InvolvedObject: corev1.ObjectReference{
			Kind:            "Pod",
			Namespace:       "default",
			Name:            "app",
			UID:             "original",
			FieldPath:       "spec.containers{app}",
			ResourceVersion: "1",
		},
		Reason:    "Failed",
		Message:   `Failed to pull image "app:old": unavailable`,
		EventTime: metav1.NewMicroTime(at),
		Source:    corev1.EventSource{Component: "kubelet", Host: "node"},
		Series:    &corev1.EventSeries{Count: 3, LastObservedTime: metav1.NewMicroTime(at.Add(time.Minute))},
	}
	event.UID = "pull-event"
	evidence, ok := PullEvidence(&event)
	if !ok {
		t.Fatal("pull event was discarded")
	}
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		NodeName: "node", Containers: []corev1.Container{{Name: "app", Image: "app:new", ImagePullPolicy: corev1.PullAlways}},
	}}
	pod.Name, pod.Namespace, pod.UID, pod.ResourceVersion = "app", "default", "original", "2"
	for _, current := range []*corev1.Pod{nil, pod} {
		input := Input{Pod: current, Events: []corev1.Event{evidence}}
		records, err := input.Normalize("cluster")
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 1 {
			t.Fatalf("got %d events, want one", len(records))
		}
		got := records[0]
		if got.PodUID != "original" || got.ReportedImage != "app:old" || got.RequestedImage != "" ||
			got.PullPolicy != "" || got.ObservationCount != 3 || got.LastObservedAt == nil ||
			!got.LastObservedAt.Equal(at.Add(time.Minute)) {
			t.Fatalf("unexpected pull event: %+v", got)
		}
	}
}
