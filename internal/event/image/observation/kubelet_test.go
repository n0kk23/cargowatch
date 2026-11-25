package observation

import (
	"testing"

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
		t.Fatalf(
			"unexpected image evidence for pod UID %q: %s %q",
			evidence.InvolvedObject.UID,
			kind,
			name,
		)
	}

	event.Source.Component = "another-controller"
	if _, ok := PullEvidence(&event); ok {
		t.Fatal("accepted event from another controller")
	}
}
