package observation

import (
	"strings"

	corev1 "k8s.io/api/core/v1"

	"cargowatch/internal/event/image"
)

func appendKubeletEvents(records []image.Event, base image.Event, specs map[string]containerSpec, events []corev1.Event) []image.Event {
	for _, event := range events {
		spec, ok := specs[event.InvolvedObject.FieldPath]
		if !ok || event.UID == "" || event.InvolvedObject.Kind != "Pod" ||
			string(event.InvolvedObject.UID) != base.PodUID || event.InvolvedObject.Namespace != base.Namespace ||
			(event.Source.Component != "kubelet" && event.ReportingController != "kubelet") ||
			(event.Source.Host != "" && event.Source.Host != base.Node) {
			continue
		}

		record, ok := kubeletEvidence(base, spec, event)
		if ok {
			records = append(records, record)
		}
	}
	return records
}

func kubeletEvidence(record image.Event, spec containerSpec, event corev1.Event) (image.Event, bool) {
	prefix, remainder, ok := strings.Cut(event.Message, "\"")
	reportedImage, suffix, closed := strings.Cut(remainder, "\"")
	if !ok || !closed || reportedImage == "" {
		return image.Event{}, false
	}

	switch {
	case event.Reason == "Pulled" && prefix == "Successfully pulled image ":
		record.Kind, record.Origin = image.Pulled, image.Registry
	case event.Reason == "Pulled" && prefix == "Container image " && strings.HasPrefix(suffix, " already present on machine"):
		record.Kind = image.Cached
	case event.Reason == "Failed" && prefix == "Failed to pull image ":
		record.Kind = image.PullFailed
	default:
		return image.Event{}, false
	}

	occurred := event.EventTime.Time
	if occurred.IsZero() {
		occurred = event.FirstTimestamp.Time
	}
	if occurred.IsZero() {
		occurred = event.CreationTimestamp.Time
	}
	if occurred.IsZero() {
		return image.Event{}, false
	}

	record.ID, record.OccurredAt = string(event.UID), occurred.UTC()
	record.Container, record.RequestedImage, record.ReportedImage = spec.name, spec.image, reportedImage
	record.PullPolicy, record.Source = spec.policy, image.Kubelet
	return record, true
}
