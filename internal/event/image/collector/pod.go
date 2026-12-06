package collector

import corev1 "k8s.io/api/core/v1"

func snapshot(pod *corev1.Pod) *corev1.Pod {
	result := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeName: pod.Spec.NodeName,
		},
		Status: corev1.PodStatus{
			ContainerStatuses:          containerStatuses(pod.Status.ContainerStatuses),
			InitContainerStatuses:      containerStatuses(pod.Status.InitContainerStatuses),
			EphemeralContainerStatuses: containerStatuses(pod.Status.EphemeralContainerStatuses),
		},
	}
	result.Name, result.Namespace, result.UID = pod.Name, pod.Namespace, pod.UID
	result.ResourceVersion = pod.ResourceVersion

	for _, container := range pod.Spec.Containers {
		result.Spec.Containers = append(result.Spec.Containers, corev1.Container{Name: container.Name, Image: container.Image, ImagePullPolicy: container.ImagePullPolicy})
	}
	for _, container := range pod.Spec.InitContainers {
		result.Spec.InitContainers = append(result.Spec.InitContainers, corev1.Container{Name: container.Name, Image: container.Image, ImagePullPolicy: container.ImagePullPolicy})
	}
	for _, container := range pod.Spec.EphemeralContainers {
		var projected corev1.EphemeralContainer
		projected.Name, projected.Image, projected.ImagePullPolicy = container.Name, container.Image, container.ImagePullPolicy
		result.Spec.EphemeralContainers = append(result.Spec.EphemeralContainers, projected)
	}
	return result
}

func containerStatuses(statuses []corev1.ContainerStatus) []corev1.ContainerStatus {
	var result []corev1.ContainerStatus
	for _, status := range statuses {
		previous := status.LastTerminationState.Terminated
		if status.ContainerID == "" && previous == nil {
			continue
		}

		var state corev1.ContainerState
		switch {
		case status.State.Running != nil:
			state.Running = &corev1.ContainerStateRunning{StartedAt: status.State.Running.StartedAt}
		case status.State.Terminated != nil:
			state.Terminated = &corev1.ContainerStateTerminated{StartedAt: status.State.Terminated.StartedAt}
		}

		projected := corev1.ContainerStatus{
			Name:        status.Name,
			Image:       status.Image,
			ImageID:     status.ImageID,
			ContainerID: status.ContainerID,
			State:       state,
		}
		if previous != nil {
			projected.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
				ContainerID: previous.ContainerID,
				StartedAt:   previous.StartedAt,
			}
		}
		if state.Running != nil || state.Terminated != nil || previous != nil {
			result = append(result, projected)
		}
	}
	return result
}
