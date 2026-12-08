package collector

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
)

func TestSnapshotKeepsPreviousContainerStart(t *testing.T) {
	started := metav1.Unix(10, 0)
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{Name: "app", Image: "new", Env: []corev1.EnvVar{{Name: "CONFIG", Value: "internal"}}}}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:    "app",
			Image:   "new",
			ImageID: "new-id",
			State:   corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ContainerID: "previous", StartedAt: started,
			}},
		}}},
	}
	pod.Name, pod.Namespace, pod.UID = "pod", "default", "pod-uid"

	input := observation.Input{Pod: snapshot(pod)}
	if len(input.Pod.Spec.Containers[0].Env) != 0 {
		t.Fatal("pod snapshot includes environment variables")
	}
	records, err := input.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("got %d events, want one", len(records))
	}
	got := records[0]
	if got.Source != image.PodLastTermination || got.Kind != image.Used || got.ContainerID != "previous" ||
		!got.OccurredAt.Equal(started.Time) || got.RequestedImage != "" || got.ReportedImage != "" || got.ImageID != "" {
		t.Fatalf("unexpected previous start: %+v", got)
	}

	status := &pod.Status.ContainerStatuses[0]
	status.ContainerID = "current"
	status.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Unix(20, 0)}}
	input.Pod = snapshot(pod)
	records, err = input.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].ContainerID != "current" || records[0].Source != image.PodStatus ||
		image.KeyOf(records[1]) != image.KeyOf(got) {
		t.Fatalf("unexpected records after restart: %+v", records)
	}
}
