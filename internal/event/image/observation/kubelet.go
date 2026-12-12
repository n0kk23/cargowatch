package observation

import (
	"strings"

	corev1 "k8s.io/api/core/v1"

	"cargowatch/internal/event/image"
)

func appendKubeletEvents(records []image.Event, pod *corev1.Pod, specs map[string]containerSpec, events []corev1.Event) []image.Event {
	for _, event := range events {
		ref := event.InvolvedObject
		if !isPodPullReference(event) {
			continue
		}
		if pod != nil && (ref.UID != pod.UID || ref.Namespace != pod.Namespace || ref.Name != pod.Name ||
			(event.Source.Host != "" && event.Source.Host != pod.Spec.NodeName)) {
			continue
		}
		kind, reportedImage := pullKind(event)
		group, field, ok := strings.Cut(ref.FieldPath, "{")
		container, closed := strings.CutSuffix(field, "}")
		if kind == "" || !ok || !closed || container == "" {
			continue
		}
		switch group {
		case "spec.containers", "spec.initContainers", "spec.ephemeralContainers":
		default:
			continue
		}
		occurred := event.EventTime.Time
		if occurred.IsZero() {
			occurred = event.FirstTimestamp.Time
		}
		if occurred.IsZero() {
			occurred = event.CreationTimestamp.Time
		}
		if occurred.IsZero() {
			continue
		}
		node := event.Source.Host
		if node == "" && pod != nil {
			node = pod.Spec.NodeName
		}

		record := image.Event{
			ID:               string(event.UID),
			OccurredAt:       occurred.UTC(),
			Node:             node,
			Namespace:        ref.Namespace,
			Pod:              ref.Name,
			PodUID:           string(ref.UID),
			Container:        container,
			ReportedImage:    reportedImage,
			Kind:             kind,
			Origin:           image.Unknown,
			Source:           image.Kubelet,
			ObservationCount: max(1, event.Count),
		}
		if kind == image.Pulled {
			record.Origin = image.Registry
		}
		last := event.LastTimestamp.Time
		if event.Series != nil {
			record.ObservationCount = max(record.ObservationCount, event.Series.Count)
			if event.Series.LastObservedTime.Time.After(last) {
				last = event.Series.LastObservedTime.Time
			}
		}
		if !last.IsZero() && !last.Before(occurred) {
			utc := last.UTC()
			record.LastObservedAt = &utc
		}
		if pod != nil && ref.ResourceVersion != "" && ref.ResourceVersion == pod.ResourceVersion {
			if spec, ok := specs[ref.FieldPath]; ok {
				record.RequestedImage, record.PullPolicy = spec.image, spec.policy
			}
		}
		records = append(records, record)
	}
	return records
}

func isPodPullReference(event corev1.Event) bool {
	ref := event.InvolvedObject
	return event.UID != "" && ref.Kind == "Pod" && ref.UID != "" && ref.Name != "" &&
		ref.Namespace != "" && ref.FieldPath != "" &&
		(event.Source.Component == "kubelet" || event.ReportingController == "kubelet")
}

func pullKind(event corev1.Event) (image.Kind, string) {
	prefix, remainder, ok := strings.Cut(event.Message, "\"")
	reportedImage, suffix, closed := strings.Cut(remainder, "\"")
	if !ok || !closed || reportedImage == "" {
		return "", ""
	}

	switch {
	case event.Reason == "Pulled" && prefix == "Successfully pulled image ":
		return image.Pulled, reportedImage
	case event.Reason == "Pulled" && prefix == "Container image " && strings.HasPrefix(suffix, " already present on machine"):
		return image.Cached, reportedImage
	case event.Reason == "Failed" && prefix == "Failed to pull image ":
		return image.PullFailed, reportedImage
	default:
		return "", ""
	}
}
