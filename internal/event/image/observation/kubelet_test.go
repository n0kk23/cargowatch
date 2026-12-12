package observation

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		NodeName: "node", Containers: []corev1.Container{{Name: "app", Image: "app:new", ImagePullPolicy: corev1.PullAlways}},
	}}
	pod.Name, pod.Namespace, pod.UID, pod.ResourceVersion = "app", "default", "original", "2"
	for _, current := range []*corev1.Pod{nil, pod} {
		input := Input{Pod: current, Events: []corev1.Event{event}}
		records, err := input.Normalize()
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
