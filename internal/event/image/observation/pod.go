package observation

import (
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"

	"cargowatch/internal/event/image"
)

type containerSpec struct {
	name   string
	image  string
	policy corev1.PullPolicy
}

func podEvents(clusterID string, pod *corev1.Pod, events []corev1.Event) ([]image.Event, error) {
	if pod == nil || pod.UID == "" || pod.Name == "" || pod.Namespace == "" || pod.Spec.NodeName == "" {
		return nil, errors.New("scheduled pod metadata required")
	}

	specs := make(map[string]containerSpec)
	for _, c := range pod.Spec.Containers {
		specs["spec.containers{"+c.Name+"}"] = containerSpec{c.Name, c.Image, c.ImagePullPolicy}
	}
	for _, c := range pod.Spec.InitContainers {
		specs["spec.initContainers{"+c.Name+"}"] = containerSpec{c.Name, c.Image, c.ImagePullPolicy}
	}
	for _, c := range pod.Spec.EphemeralContainers {
		specs["spec.ephemeralContainers{"+c.Name+"}"] = containerSpec{c.Name, c.Image, c.ImagePullPolicy}
	}

	base := image.Event{
		ClusterID: clusterID,
		Node:      pod.Spec.NodeName,
		Namespace: pod.Namespace,
		Pod:       pod.Name,
		PodUID:    string(pod.UID),
		Origin:    image.Unknown,
	}
	var records []image.Event
	for _, group := range []struct {
		prefix   string
		statuses []corev1.ContainerStatus
	}{
		{"spec.containers", pod.Status.ContainerStatuses},
		{"spec.initContainers", pod.Status.InitContainerStatuses},
		{"spec.ephemeralContainers", pod.Status.EphemeralContainerStatuses},
	} {
		for _, status := range group.statuses {
			spec, ok := specs[group.prefix+"{"+status.Name+"}"]
			if !ok {
				continue
			}

			var started time.Time
			switch {
			case status.State.Running != nil:
				started = status.State.Running.StartedAt.Time
			case status.State.Terminated != nil:
				started = status.State.Terminated.StartedAt.Time
			}
			if status.ContainerID != "" && !started.IsZero() {
				event := base
				event.ID, event.OccurredAt = status.ContainerID, started.UTC()
				event.Container, event.ContainerID = spec.name, status.ContainerID
				event.RequestedImage, event.ReportedImage, event.ImageID = spec.image, status.Image, status.ImageID
				event.PullPolicy, event.Kind, event.Source = spec.policy, image.Used, image.PodStatus
				records = append(records, event)
			}

			previous := status.LastTerminationState.Terminated
			if previous != nil && previous.ContainerID != "" && !previous.StartedAt.IsZero() &&
				(previous.ContainerID != status.ContainerID || started.IsZero()) {
				event := base
				event.ID, event.OccurredAt = previous.ContainerID, previous.StartedAt.UTC()
				event.Container, event.ContainerID = spec.name, previous.ContainerID
				event.Kind, event.Source = image.Used, image.PodLastTermination
				records = append(records, event)
			}
		}
	}

	return appendKubeletEvents(records, clusterID, pod, specs, events), nil
}
