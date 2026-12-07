//go:build integration

package collector

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	eventmodel "cargowatch/internal/event"
	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
	imageservice "cargowatch/internal/event/image/service"
)

func TestCollectImagesFromKubernetes(t *testing.T) {
	at := metav1.Unix(1, 0)
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeName: "node",
			Containers: []corev1.Container{{
				Name:            "app",
				Image:           "busybox",
				ImagePullPolicy: corev1.PullIfNotPresent,
				Env:             []corev1.EnvVar{{Name: "CONFIG", Value: "internal"}},
			}},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "app",
				Image:       "busybox",
				ImageID:     "sha256:busybox",
				ContainerID: "containerd://app",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at}},
			}},
		},
	}
	pod.Name, pod.Namespace, pod.UID = "app", "default", "pod-id"
	event := &corev1.Event{
		InvolvedObject: corev1.ObjectReference{
			Kind:      "Pod",
			Namespace: pod.Namespace,
			Name:      pod.Name,
			UID:       pod.UID,
			FieldPath: "spec.containers{app}",
		},
		Reason:  "Pulled",
		Message: `Successfully pulled image "busybox" in 1s`,
		Source:  corev1.EventSource{Component: "kubelet"},
	}
	event.Name, event.Namespace, event.UID = "app.pull", pod.Namespace, "event-id"
	event.CreationTimestamp = at

	client := fake.NewClientset(pod, event)
	store := &collectStore{observed: make(chan []image.Event, 2)}
	images := imageservice.New(store)
	ingest := func(ctx context.Context, input observation.Input) error {
		if input.Pod != nil && len(input.Pod.Spec.Containers[0].Env) != 0 {
			t.Error("pod snapshot includes environment variables")
		}
		scope := eventmodel.Cluster{OrganizationID: "organization", ClusterID: "cluster"}
		return images.IngestObservation(ctx, scope, input)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(
			ctx,
			client,
			ingest,
			zap.NewNop(),
		)
	}()

	var kinds []image.Kind
	for !slices.Contains(kinds, image.Used) || !slices.Contains(kinds, image.Pulled) {
		select {
		case records := <-store.observed:
			for _, record := range records {
				if record.PodUID != string(pod.UID) {
					t.Errorf("observed Pod UID %q, want %q", record.PodUID, pod.UID)
				}
				if record.Node != pod.Spec.NodeName {
					t.Errorf("observed node %q, want %q", record.Node, pod.Spec.NodeName)
				}
				kinds = append(kinds, record.Kind)
			}
		case err := <-done:
			t.Fatalf("collector stopped before delivering observations: %v", err)
		case <-ctx.Done():
			t.Fatalf("observed kinds %v, want %q and %q", kinds, image.Used, image.Pulled)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("collector did not stop after cancellation")
	}
}

type collectStore struct {
	observed chan []image.Event
	failed   bool
}

func (s *collectStore) InsertImages(ctx context.Context, _ string, records []image.Event) error {
	if !s.failed {
		s.failed = true
		return errors.New("temporary write failure")
	}
	select {
	case s.observed <- records:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (*collectStore) ListImages(context.Context, image.Query) ([]image.Event, error) {
	return nil, errors.New("unexpected image query")
}
